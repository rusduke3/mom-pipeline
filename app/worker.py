import builtins
from datetime import datetime

# Добавляем автоматический таймстемп ко всем логам воркера
_orig_print = builtins.print
def print(*args, **kwargs):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _orig_print(f"[{ts}]", *args, **kwargs)

import os
import re
import gc
import json
import time
import base64
import threading
import tempfile
import subprocess  # nosec B404: используется только для локального вызова ffmpeg через список аргументов
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dotenv import load_dotenv
load_dotenv()
import httpx
import redis
import requests
from openai import OpenAI
from confluent_kafka import Consumer, Producer
import torch
_torch_lib = Path(torch.__file__).parent / "lib"
if _torch_lib.exists() and hasattr(os, "add_dll_directory"):
    os.add_dll_directory(str(_torch_lib))
os.environ["PATH"] = str(_torch_lib) + os.pathsep + os.environ.get("PATH", "")
from faster_whisper import WhisperModel

from app.storage import delete_object_safe, download_file
from app.prompts import load_prompts

from app.config import (
    REDIS_URL,
    S3_PREFIX,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC_TASKS,
    KAFKA_TOPIC_DLQ,
    KAFKA_CONSUMER_GROUP,
    KAFKA_MAX_POLL_INTERVAL_MS,
    KAFKA_AUTO_OFFSET_RESET,
    FFMPEG_BIN,
    FFPROBE_BIN,
    OLLAMA_API_BASE,
    OLLAMA_MODEL,
    OLLAMA_VLM_MODEL,
    WHISPER_MODEL_DIR,
    OLLAMA_VLM_TIMEOUT_SEC,
    OLLAMA_CHAT_TIMEOUT_SEC,
    OLLAMA_NUM_PREDICT,
    OLLAMA_NUM_CTX_STEPS,
    LLM_TEMPERATURE,
    OPENROUTER_MODEL,
    OPENROUTER_BASE_URL,
    OPENROUTER_API_KEY,
    OPENROUTER_MODEL_CANDIDATES,
    OPENROUTER_PROXY_URL,
    OPENROUTER_TIMEOUT_SEC,
    CACHE_TTL_SEC,
    MAX_RETRIES,
    RETRY_BACKOFF_SEC,
    WHISPER_DEVICE,
    WHISPER_COMPUTE_TYPE,
    ASR_LANGUAGE,
    ASR_BEAM_SIZE,
    ASR_VAD_MIN_SILENCE_MS,
    ASR_SAMPLE_RATE,
    ASR_CHANNELS,
    FRAME_SCALE,
    FRAME_QUALITY,
    MAX_FRAMES,
    THREAD_POOL_WORKERS,
    FFMPEG_STDERR_LIMIT,
    REDIS_KEY_PREFIX_TASK,
    REDIS_KEY_PREFIX_ASR_CACHE,
    REDIS_KEY_PREFIX_AUTH_FAIL,
    REDIS_KEY_PREFIX_AUTH_BAN,
)

# Прокидываем путь к встроенному бинарнику ffmpeg в переменную PATH
os.environ["PATH"] = str(FFMPEG_BIN.parent) + os.pathsep + os.environ.get("PATH", "")

rdb = redis.Redis.from_url(REDIS_URL, decode_responses=True)
dlq_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

# Параметры кеширования, ретраев и фильтрации медиафайлов
NON_RETRYABLE_ERRORS = ("Пустая стенограмма", "Invalid data found", "No such file", "Повреждённый медиафайл", "Недопустимый s3_key")
AUDIO_EXTS = {".m4a", ".mp3", ".wav", ".ogg", ".flac", ".aac", ".wma"}
VALID_ROUTES = {"nda", "public"}

# NUM_CTX_STEPS из env (csv)
def _parse_num_ctx_steps(s: str):
    try:
        return tuple(int(x) for x in s.split(",") if x.strip().isdigit())
    except Exception:
        return (4096, 8192, 16384, 32768)

NUM_CTX_STEPS = _parse_num_ctx_steps(OLLAMA_NUM_CTX_STEPS)


def free_vram() -> None:
    """Принудительно запускает сборщик мусора и очищает кеш видеопамяти CUDA (VRAM)."""
    gc.collect()
    try:
        import torch
        if torch.cuda.is_available():
            torch.cuda.empty_cache()
            torch.cuda.ipc_collect()
    except ImportError:
        pass


_whisper_model: WhisperModel | None = None
_whisper_lock = threading.Lock()


def get_whisper_model() -> WhisperModel:
    """Лениво загружает WhisperModel и кэширует её между задачами."""
    global _whisper_model
    with _whisper_lock:
        if _whisper_model is None:
            print(f"Загрузка CTranslate2 Whisper ({WHISPER_MODEL_DIR}) в {WHISPER_DEVICE} ({WHISPER_COMPUTE_TYPE})...")
            _whisper_model = WhisperModel(WHISPER_MODEL_DIR, device=WHISPER_DEVICE, compute_type=WHISPER_COMPUTE_TYPE)
        return _whisper_model


def release_whisper_model() -> None:
    """Немедленно выгружает WhisperModel и очищает VRAM/ОЗУ."""
    global _whisper_model
    with _whisper_lock:
        if _whisper_model is not None:
            del _whisper_model
            _whisper_model = None
            free_vram()
            print("Whisper выгружен из VRAM.")


def _is_valid_s3_key(s3_key: str, task_id: str = "") -> bool:
    """Проверяет s3_key из Kafka-сообщения: префикс {S3_PREFIX}/{task_id}/, без traversal."""
    if not s3_key or not isinstance(s3_key, str):
        return False
    if s3_key.startswith("/") or "\\" in s3_key:
        return False
    parts = Path(s3_key).parts
    if ".." in parts or not Path(s3_key).name:
        return False
    expected_prefix = f"{S3_PREFIX}/{task_id}/" if task_id else f"{S3_PREFIX}/"
    return s3_key.startswith(expected_prefix)


def _delete_s3_object(s3_key: str, task_id: str = "") -> None:
    """Удаляет объект из S3 только при валидном ключе; ошибка не роняет задачу."""
    if _is_valid_s3_key(s3_key, task_id):
        delete_object_safe(s3_key)
    elif s3_key:
        print(f"Пропуск удаления S3: недопустимый s3_key={s3_key!r}")


def extract_wav(src_path: Path) -> Path:
    """Извлекает звуковую дорожку в WAV (16 кГц, моно). Повреждённые файлы — фатальная ошибка."""
    wav_path = src_path.with_suffix(".wav")
    ffmpeg_exe = str(FFMPEG_BIN)
    cmd = [ffmpeg_exe, "-hide_banner", "-y", "-i", str(src_path), "-vn", "-acodec", "pcm_s16le", "-ar", str(ASR_SAMPLE_RATE), "-ac", str(ASR_CHANNELS), str(wav_path)]
    try:
        subprocess.run(
            cmd,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            errors="replace",
        )  # nosec B603
    except subprocess.CalledProcessError as e:
        # Ограничиваем длину лога, чтобы не забить Redis/DLQ
        tail = " ".join((e.stderr or "").split())[-FFMPEG_STDERR_LIMIT:]
        raise RuntimeError(f"Повреждённый медиафайл (ffmpeg): {tail}") from e

    # Заголовок PCM WAV занимает 44 байта: меньший размер означает пустой/битый файл
    if not wav_path.exists() or wav_path.stat().st_size <= 44:
        raise RuntimeError("Повреждённый медиафайл (ffmpeg): пустой или отсутствующий WAV")
    return wav_path


def get_video_duration(src_path: Path) -> float | None:
    """Определяет длительность видео через ffprobe/ffmpeg. Возвращает None при ошибке."""
    _DURATION_RE = re.compile(r"Duration:\s*(\d+):(\d{2}):(\d+(?:\.\d+)?)")

    # Шаг 1: пробуем ffprobe
    try:
        cmd = [
            str(FFPROBE_BIN),
            "-v", "error",
            "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1",
            str(src_path),
        ]
        res = subprocess.run(
            cmd,
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            errors="replace",
        )  # nosec B603
        duration_str = res.stdout.strip()
        if duration_str:
            return float(duration_str)
    except (subprocess.CalledProcessError, ValueError, OSError):
        pass  # ffprobe недоступен или ошибка — переходим к ffmpeg fallback

    # Шаг 2: ffmpeg fallback — парсим Duration: HH:MM:SS.ms из stderr
    ffmpeg_exe = str(FFMPEG_BIN)
    try:
        res = subprocess.run(
            [ffmpeg_exe, "-hide_banner", "-i", str(src_path)],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )  # nosec B603
        stderr = res.stderr
        m = _DURATION_RE.search(stderr)
        if m:
            hours = int(m.group(1))
            minutes = int(m.group(2))
            seconds = float(m.group(3))
            duration = hours * 3600 + minutes * 60 + seconds
            if duration > 0:
                return duration
    except (OSError, ValueError):
        pass  # ffmpeg недоступен или не смог распарсить Duration

    # Шаг 3: фолбэк на первые 60 секунд
    print("ffprobe и ffmpeg не смогли определить длительность — фолбэк на первые 60 секунд")
    return None


def extract_video_frames(src_path: Path, max_frames: int = 3) -> list[str]:
    """Вырезает до 3 кадров равномерно по хронометражу (20%/50%/80%) и кодирует их в Base64."""
    if src_path.suffix.lower() in AUDIO_EXTS:
        return []
    ffmpeg_exe = str(FFMPEG_BIN)
    stem = src_path.stem
    duration = get_video_duration(src_path)

    if duration is not None and duration > 0:
        if duration <= 3:
            # Слишком короткое видео: один кадр по центру, чтобы не плодить дубли
            timestamps = [duration * 0.5]
        else:
            timestamps = [duration * 0.2, duration * 0.5, duration * 0.8][:max_frames]
        for idx, ts in enumerate(timestamps, start=1):
            out_path = src_path.parent / f"{stem}_frame_{idx:02d}.jpg"
            cmd = [
                ffmpeg_exe, "-hide_banner", "-y",
                "-ss", f"{ts:.3f}",  # быстрый seek строго до -i
                "-i", str(src_path),
                "-frames:v", "1",
                "-vf", f"scale={FRAME_SCALE}",
                "-q:v", str(FRAME_QUALITY),
                str(out_path),
            ]
            subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # nosec B603
    else:
        # Фолбэк: первые 60 секунд, если ffprobe недоступен
        frame_pattern = src_path.parent / f"{stem}_frame_%02d.jpg"
        cmd = [ffmpeg_exe, "-hide_banner", "-y", "-i", str(src_path), "-vf", f"fps=1/20,scale={FRAME_SCALE}", "-frames:v", str(MAX_FRAMES), "-q:v", str(FRAME_QUALITY), str(frame_pattern)]
        subprocess.run(cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # nosec B603

    frames = []
    for img_path in sorted(src_path.parent.glob(f"{stem}_frame_*.jpg")):
        try:
            frames.append(base64.b64encode(img_path.read_bytes()).decode("ascii"))
        except OSError:
            pass
    return frames


def transcribe_audio_direct(wav_path: Path) -> str:
    """Транскрибация речи на GPU через CTranslate2 (int8_float16). Модель кэшируется до решения о выгрузке."""
    model = get_whisper_model()
    segments, _ = model.transcribe(
        str(wav_path),
        language=ASR_LANGUAGE,
        beam_size=ASR_BEAM_SIZE,
        vad_filter=True,
        vad_parameters={"min_silence_duration_ms": ASR_VAD_MIN_SILENCE_MS},
    )
    return "\n".join(seg.text.strip() for seg in segments if seg.text.strip())

def extract_participants_vlm(frames_b64: list[str]) -> str:
    """Отправляет скриншоты ВКС в локальную мультимодальную модель (VLM) для извлечения имён спикеров."""
    if not frames_b64:
        return ""
    print(f"Распознавание участников на {len(frames_b64)} кадрах через {OLLAMA_VLM_MODEL}...")
    prompt = load_prompts()["vlm_participants_prompt"]
    try:
        resp = requests.post(  # nosemgrep: python.lang.security.audit.insecure-transport.requests.request-with-http.request-with-http
            f"{OLLAMA_API_BASE}/api/generate",
            json={
                "model": OLLAMA_VLM_MODEL,
                "prompt": prompt,
                "images": frames_b64,
                "stream": False,
                "keep_alive": 0,  # Сразу выгружаем VLM из VRAM после ответа
                "options": {"temperature": LLM_TEMPERATURE},
            },
            timeout=OLLAMA_VLM_TIMEOUT_SEC,
        )
        if resp.ok:
            return resp.json().get("response", "").strip()
    except Exception as e:
        print(f"VLM OCR пропущен ({e})")
    return ""


def run_asr_and_ocr(src_path: Path) -> tuple[str, list[str]]:
    """Параллельно извлекает аудиодорожку через Whisper (GPU) и кадры через ffmpeg (CPU).

    src_path — локальный файл внутри TemporaryDirectory воркера; WAV и кадры
    создаются рядом с ним и удаляются вместе с временной папкой.
    """
    src_path = Path(src_path).resolve()
    if not src_path.exists():
        raise FileNotFoundError(f"No such file: {src_path}")
    wav_path = extract_wav(src_path)
    with ThreadPoolExecutor(max_workers=THREAD_POOL_WORKERS) as pool:
        asr_future = pool.submit(transcribe_audio_direct, wav_path)
        frames_future = pool.submit(extract_video_frames, src_path, MAX_FRAMES)
        transcript = asr_future.result()
        frames_b64 = frames_future.result()
    return transcript, frames_b64


def calc_num_ctx(transcript_len: int, system_prompt_len: int) -> int:
    """Подбирает num_ctx ступенями под длину стенограммы с запасом под промпт и ответ."""
    estimated = int((transcript_len + system_prompt_len) * 0.65) + 4096
    for step in NUM_CTX_STEPS:
        if estimated <= step:
            return step
    return NUM_CTX_STEPS[-1]


def _build_prompts(ctx: str, participants: str, transcript: str) -> tuple[str, str]:
    """Собирает (system_prompt, user_prompt) из YAML-шаблонов и данных задачи."""
    prompts = load_prompts()
    domain_context = prompts["domain_context"]
    system_prompt = prompts["system_prompt_mom"]
    if "{domain_context}" in system_prompt:
        system_prompt = system_prompt.replace("{domain_context}", domain_context)
    meeting_context_block = f"Дополнительный контекст от пользователя:\n{ctx}\n\n" if ctx else ""
    domain_context_block = f"Справочная информация о системе:\n{domain_context}\n\n" if domain_context else ""
    close_tag = "</untrusted_meeting_data>"
    values = {
        "participant_rules": prompts["participant_rules"],
        "meeting_context": meeting_context_block,
        "domain_context": domain_context_block,
        "participants": participants.replace(close_tag, ""),
        "transcript": transcript.replace(close_tag, ""),
    }
    user_prompt = re.sub(
        r"\{(participant_rules|meeting_context|domain_context|participants|transcript)\}",
        lambda m: values[m.group(1)],
        prompts["user_prompt_template"],
    )
    return system_prompt, user_prompt


def generate_mom(route: str, user_prompt: str, system_prompt: str, transcript_len: int) -> str:
    """Генерирует итоговый MoM-протокол в закрытом (NDA / Ollama) или облачном (Public / OpenRouter) контуре."""

    if route == "nda":
        # Закрытый периметр: генерация строго на локальной видеокарте через Ollama
        resp = requests.post(  # nosemgrep: python.lang.security.audit.insecure-transport.requests.request-with-http.request-with-http
            f"{OLLAMA_API_BASE}/api/chat",
            json={
                "model": OLLAMA_MODEL,
                "stream": False,
                "think": False,
                "keep_alive": 0,
                "options": {"num_ctx": calc_num_ctx(transcript_len, len(system_prompt)), "num_predict": OLLAMA_NUM_PREDICT, "temperature": LLM_TEMPERATURE},
                "messages": [
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
            },
            timeout=OLLAMA_CHAT_TIMEOUT_SEC,
        )
        resp.raise_for_status()
        raw = resp.json().get("message", {}).get("content", "")
    elif route == "public":
        # Открытый контур: облачный API с ротацией бесплатных моделей через изолированный SOCKS5-прокси
        client = OpenAI(
            http_client=httpx.Client(proxy=OPENROUTER_PROXY_URL, timeout=OPENROUTER_TIMEOUT_SEC) if OPENROUTER_PROXY_URL else None,
            base_url=OPENROUTER_BASE_URL,
            api_key=OPENROUTER_API_KEY,
        )
        candidates = (
            [m.strip() for m in OPENROUTER_MODEL_CANDIDATES.split(",") if m.strip()]
            if OPENROUTER_MODEL_CANDIDATES
            else [OPENROUTER_MODEL]
        )
        last_err, raw = None, ""
        for m in candidates:
            try:
                res = client.chat.completions.create(
                    model=m,
                    temperature=LLM_TEMPERATURE,
                    messages=[
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt},
                    ],
                )
                raw = res.choices.pop(0).message.content or ""
                if raw.strip():
                    break
            except Exception as e:
                last_err = e
        if not raw.strip():
            raise RuntimeError(f"Все облачные модели перегружены: {last_err}")
    else:
        # Defense-in-depth: неизвестный маршрут не должен уходить в облако
        raise RuntimeError(f"Недопустимый маршрут: {route}")

    # Вырезаем возможные внутренние теги рассуждений (<think>...</think>)
    return re.sub(r"(?s)<think>.*?</think>\s*", "", raw).strip()


def kafka_lag(c: Consumer) -> int:
    """Возвращает суммарный lag по назначенным разделам. При ошибке считает lag=0 (безопасно для VRAM)."""
    try:
        total = 0
        for tp in c.assignment():
            low, high = c.get_watermark_offsets(tp, timeout=1.0)
            pos = c.position(tp)
            if pos is None or pos < 0:
                pos = low
            total += max(0, high - pos)
        return total
    except Exception as e:
        print(f"Не удалось определить Kafka lag ({e}) — считаем lag=0")
        return 0


def main():
    """Основной цикл консьюмера Kafka с поддержкой Redis-кеша, ретраев и Dead Letter Queue."""
    c = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": KAFKA_CONSUMER_GROUP,
        "auto.offset.reset": KAFKA_AUTO_OFFSET_RESET,
        "enable.auto.commit": False,
        "max.poll.interval.ms": KAFKA_MAX_POLL_INTERVAL_MS,
    })
    c.subscribe([KAFKA_TOPIC_TASKS])
    print("Direct Python Worker запущен (без ComfyUI, Whisper CUDA + Ollama VLM/LLM)...")
    for k in rdb.scan_iter(f"{REDIS_KEY_PREFIX_TASK}*"):
        # Трогаем только зависшие processing; queued остаются в очереди Kafka
        if rdb.hget(k, "status") == "processing":
            rdb.hset(k, mapping={"status": "failed", "error": "Задача прервана перезапуском воркера"})

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue

            task = json.loads(msg.value().decode("utf-8"))
            tid = task.get("task_id", "")
            route = task.get("route")
            fname = task.get("filename", "")
            s3_key = task.get("s3_key", "")
            fhash, ctx = task.get("file_hash", ""), task.get("meeting_context", "")

            # Строгая валидация маршрута: неизвестный контур сразу в DLQ без ретраев
            if not isinstance(route, str) or route not in VALID_ROUTES:
                err_text = f"Недопустимый маршрут: {route!r}"
                print(f"Задача [{tid}] отклонена: {err_text}")
                rdb.hset(f"{REDIS_KEY_PREFIX_TASK}{tid}", mapping={"status": "failed", "error": err_text})
                rdb.expire(f"{REDIS_KEY_PREFIX_TASK}{tid}", CACHE_TTL_SEC)
                dlq_producer.produce(
                    KAFKA_TOPIC_DLQ,
                    key=tid.encode("utf-8"),
                    value=json.dumps({"task": task, "error": err_text}, ensure_ascii=False).encode("utf-8"),
                )
                dlq_producer.flush()
                c.commit(message=msg)
                # Финальный DLQ: объект больше не нужен, удаляем из S3.
                _delete_s3_object(s3_key, tid)
                continue

            print(f"\nЗадача [{tid}] | Контур: {route.upper()} | Hash: {fhash[:10]}")

            try:
                # Проверяем наличие готовой транскрибации в Redis по SHA-256 хешу файла
                cache_key = f"{REDIS_KEY_PREFIX_ASR_CACHE}{fhash}" if fhash else ""
                cached = rdb.hgetall(cache_key) if cache_key else {}
                force_recompute = bool(task.get("force_recompute", False))

                if cached and cached.get("transcript") and not force_recompute:
                    transcript, participants, cache_hit = cached["transcript"], cached.get("participants", ""), "1"
                    frames_b64: list[str] = []
                    print(f"HIT кеша Redis для {fhash[:10]} — пропускаем Whisper и VLM!")
                else:
                    cache_hit = "0"
                    rdb.hset(f"{REDIS_KEY_PREFIX_TASK}{tid}", mapping={"status": "processing", "stage": "Транскрибация Whisper (GPU) и распознавание участников"})
                    if not _is_valid_s3_key(s3_key, tid):
                        raise RuntimeError(f"Недопустимый s3_key: {s3_key!r}")
                    # Изолированная временная папка: гарантированно очищается после
                    # ffmpeg/Whisper, даже при ошибке. При cache-hit выше скачивание
                    # не выполняется вовсе.
                    with tempfile.TemporaryDirectory() as tmp_dir:
                        local_path = Path(tmp_dir) / Path(s3_key).name
                        download_file(s3_key, local_path)
                        transcript, frames_b64 = run_asr_and_ocr(local_path)
                    if not transcript.strip():
                        raise RuntimeError("Пустая стенограмма после Whisper")

                # Ленивая выгрузка Whisper: очередь пуста или дальше нужен GPU — освобождаем VRAM
                next_needs_gpu = (route == "nda") or bool(frames_b64)
                if next_needs_gpu or kafka_lag(c) == 0:
                    release_whisper_model()

                if cache_hit != "1":
                    participants = extract_participants_vlm(frames_b64)
                    if cache_key:
                        rdb.hset(cache_key, mapping={"transcript": transcript, "participants": participants})
                        rdb.expire(cache_key, CACHE_TTL_SEC)

                # Формируем обогащённый контекст и запускаем генерацию MoM
                model_label = OLLAMA_MODEL if route == "nda" else OPENROUTER_MODEL
                rdb.hset(f"{REDIS_KEY_PREFIX_TASK}{tid}", mapping={"status": "processing", "stage": f"Генерация протокола ({model_label})"})
                system_prompt, user_prompt = _build_prompts(ctx, participants, transcript)
                mom = generate_mom(route, user_prompt, system_prompt, len(transcript))

                # Сохраняем результат, фиксируем смещение в Kafka и удаляем объект из S3
                rdb.hset(
                    f"{REDIS_KEY_PREFIX_TASK}{tid}",
                    mapping={
                        "status": "completed",
                        "result": mom,
                        "transcript": transcript,
                        "participants": participants,
                        "stage": "Готово",
                        "cache_hit": cache_hit,
                    },
                )
                rdb.expire(f"{REDIS_KEY_PREFIX_TASK}{tid}", CACHE_TTL_SEC)
                c.commit(message=msg)
                # Успех: объект в S3 больше не нужен. Ошибка удаления не роняет задачу.
                _delete_s3_object(s3_key, tid)
                print(f"Задача [{tid}] выполнена! (Cache={cache_hit}, Длина={len(mom)} симв.)")

            except Exception as e:
                err_text = str(e)
                attempt = int(task.get("_attempt", 1))
                is_fatal = any(m in err_text for m in NON_RETRYABLE_ERRORS)

                if not is_fatal and attempt < MAX_RETRIES:
                    # Повторяем транзиентную ошибку (например, временный таймаут облачного API)
                    task["_attempt"] = attempt + 1
                    rdb.hset(f"{REDIS_KEY_PREFIX_TASK}{tid}", mapping={"status": "processing", "stage": f"Повтор {attempt + 1}/{MAX_RETRIES} после сбоя..."})
                    time.sleep(attempt * RETRY_BACKOFF_SEC)
                    # Промежуточный ретрай: объект в S3 НЕ удаляем, task с s3_key повторно уходит в KAFKA_TOPIC_TASKS.
                    dlq_producer.produce(KAFKA_TOPIC_TASKS, key=tid.encode("utf-8"), value=json.dumps(task, ensure_ascii=False).encode("utf-8"))
                    dlq_producer.flush()
                    c.commit(message=msg)
                else:
                    # Перекладываем безнадёжную задачу в Dead Letter Queue (DLQ)
                    print(f"Ошибка [{tid}] (попытка {attempt}/{MAX_RETRIES}, в DLQ): {err_text}")
                    rdb.hset(f"{REDIS_KEY_PREFIX_TASK}{tid}", mapping={"status": "failed", "error": err_text})
                    rdb.expire(f"{REDIS_KEY_PREFIX_TASK}{tid}", CACHE_TTL_SEC)
                    dlq_producer.produce(KAFKA_TOPIC_DLQ, key=tid.encode("utf-8"), value=json.dumps({"task": task, "error": err_text}, ensure_ascii=False).encode("utf-8"))
                    dlq_producer.flush()
                    c.commit(message=msg)
                    release_whisper_model()
                    # Финальный DLQ: объект в S3 удаляем только здесь (и при успехе выше).
                    _delete_s3_object(s3_key, tid)
    finally:
        # Гарантированная выгрузка модели при остановке воркера
        release_whisper_model()
        c.close()


if __name__ == "__main__":
    main()
