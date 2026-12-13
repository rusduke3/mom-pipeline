"""Загрузка промптов и доменного контекста из YAML-конфига.

Файл prompts.yaml (рабочий, в .gitignore) или prompts.example.yaml (шаблон)
лежит в корне проекта. load_prompts() кеширует результат по st_mtime файла:
изменения подхватываются на лету без перезапуска worker.py.
"""

import threading
from pathlib import Path

import yaml

from app.config import BASE_DIR, PARTICIPANT_RULES, SYSTEM_PROMPT_MOM

_PROMPTS_PATH = BASE_DIR / "prompts.yaml"
_PROMPTS_EXAMPLE_PATH = BASE_DIR / "prompts.example.yaml"

_cache: dict = {}
_cache_lock = threading.Lock()


def _resolve_path() -> Path:
    """Предпочитает рабочий prompts.yaml, иначе шаблон prompts.example.yaml."""
    if _PROMPTS_PATH.exists():
        return _PROMPTS_PATH
    return _PROMPTS_EXAMPLE_PATH


def _fallback_prompts() -> dict:
    """Дефолты из app.config, если YAML-файлы отсутствуют."""
    return {
        "domain_context": "",
        "participant_rules": PARTICIPANT_RULES,
        "system_prompt_mom": SYSTEM_PROMPT_MOM,
        "vlm_participants_prompt": "",
        "user_prompt_template": "",
    }


def _load_from_file(path: Path) -> dict:
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    fallback = _fallback_prompts()
    prompts = {}
    for key in fallback:
        value = raw.get(key)
        if value is None or value == "":
            value = fallback[key]
        prompts[key] = str(value).rstrip("\n")
    return prompts


def load_prompts() -> dict:
    """Возвращает промпты из prompts.yaml (или prompts.example.yaml).

    Кеширование по st_mtime: при изменении файла на диске данные
    перечитываются при следующем вызове, без перезапуска worker.py.
    Если оба файла отсутствуют — фолбэк на дефолты из app.config.
    """
    path = _resolve_path()
    try:
        mtime = path.stat().st_mtime
    except OSError:
        mtime = None

    with _cache_lock:
        if (
            mtime is not None
            and _cache.get("path") == path
            and _cache.get("mtime") == mtime
        ):
            return _cache["data"]
        data = _load_from_file(path) if mtime is not None else _fallback_prompts()
        _cache["path"] = path
        _cache["mtime"] = mtime
        _cache["data"] = data
        return data
