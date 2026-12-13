"""S3-совместимый слой хранения медиафайлов (Garage).

Единственная точка создания boto3-клиента в проекте. Все параметры
(endpoint, регион, бакет, ключи) берутся из app.config (12-Factor App),
никаких захардкоженных IP, бакетов и ключей в коде нет.

Garage доступен по IP без wildcard-DNS, поэтому обязателен path-style
addressing и подпись s3v4:
    Config(signature_version="s3v4", s3={"addressing_style": S3_ADDRESSING_STYLE})

Функции синхронные (блокирующий сетевой IO): в async Producer их нужно
вызывать через asyncio.to_thread, в синхронном Worker — напрямую.
"""

import logging
import threading
from pathlib import Path
from typing import BinaryIO, Union

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from app.config import (
    S3_ACCESS_KEY_ID,
    S3_ADDRESSING_STYLE,
    S3_BUCKET,
    S3_ENDPOINT_URL,
    S3_REGION,
    S3_SECRET_ACCESS_KEY,
)

logger = logging.getLogger(__name__)

_client = None
_client_lock = threading.Lock()


def get_s3_client():
    """Лениво создаёт и кеширует boto3 S3-клиент (синглтон, thread-safe)."""
    global _client
    if _client is not None:
        return _client
    with _client_lock:
        if _client is None:
            _client = boto3.client(
                "s3",
                endpoint_url=S3_ENDPOINT_URL,
                region_name=S3_REGION,
                aws_access_key_id=S3_ACCESS_KEY_ID,
                aws_secret_access_key=S3_SECRET_ACCESS_KEY,
                config=BotoConfig(
                    signature_version="s3v4",
                    s3={"addressing_style": S3_ADDRESSING_STYLE},
                    request_checksum_calculation="when_required",
                    response_checksum_validation="when_required",
                ),
            )
    return _client


def upload_file(local_path: Union[str, Path], s3_key: str) -> None:
    """Потоково загружает локальный файл в бакет по ключу s3_key.

    boto3 сам выбирает multipart-загрузку для больших файлов, файл
    целиком в RAM не читается.
    """
    get_s3_client().upload_file(str(local_path), S3_BUCKET, s3_key)


def upload_fileobj(fileobj: BinaryIO, s3_key: str) -> None:
    """Потоково загружает объект из file-like в бакет по ключу s3_key."""
    get_s3_client().upload_fileobj(fileobj, S3_BUCKET, s3_key)


def download_file(s3_key: str, local_path: Union[str, Path]) -> None:
    """Скачивает объект по ключу s3_key на локальный диск по пути local_path.

    Родительский каталог создаётся при необходимости.
    """
    dest = Path(local_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    get_s3_client().download_file(S3_BUCKET, s3_key, str(dest))


def download_object(s3_key: str, local_path: Union[str, Path]) -> None:
    """Алиас download_file: скачивание объекта по ключу на локальный диск."""
    download_file(s3_key, local_path)


def delete_object(s3_key: str) -> None:
    """Идемпотентно удаляет объект по ключу s3_key.

    Отсутствие объекта (NoSuchKey/404) — не ошибка. Прочие ошибки S3
    пробрасываются вызывающему коду.
    """
    if not s3_key:
        return
    try:
        get_s3_client().delete_object(Bucket=S3_BUCKET, Key=s3_key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            logger.warning("S3-объект уже отсутствует, удаление пропущено: %s", s3_key)
            return
        raise


def delete_object_safe(s3_key: str) -> bool:
    """Безопасное удаление для rollback/cleanup: никогда не бросает.

    Используется в Producer при откате и в Worker после успешной
    обработки/DLQ, когда падение задачи из-за неудачного удаления
    объекта недопустимо. Возвращает True при успехе, False при ошибке
    (ошибка логируется, объект может остаться сиротой в бакете).
    """
    if not s3_key:
        return False
    try:
        delete_object(s3_key)
        return True
    except Exception:
        logger.exception("Не удалось удалить объект S3: %s", s3_key)
        return False


__all__ = [
    "get_s3_client",
    "upload_file",
    "upload_fileobj",
    "download_file",
    "download_object",
    "delete_object",
    "delete_object_safe",
]
