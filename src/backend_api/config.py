"""Настройки HTTP-сервера из окружения процесса."""

from collections.abc import Mapping
from dataclasses import dataclass
import os
from urllib.parse import urlsplit


MAX_SUBMISSION_BODY_BYTES = 128 * 1024


@dataclass(frozen=True)
class BackendSettings:
    host: str = "127.0.0.1"
    port: int = 8000
    cors_origins: tuple[str, ...] = ()
    language_mode: str = "disabled"
    log_level: str = "info"
    access_log: bool = True


def load_backend_settings(environ: Mapping[str, str] | None = None) -> BackendSettings:
    values = os.environ if environ is None else environ
    host = values.get("BACKEND_HOST", "127.0.0.1").strip()
    if not host or any(char.isspace() for char in host):
        raise ValueError("Укажите допустимое значение BACKEND_HOST.")
    try:
        port = int(values.get("BACKEND_PORT", "8000"))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        raise ValueError("BACKEND_PORT должен быть целым числом от 1 до 65535.") from None

    origins = tuple(origin.strip() for origin in values.get("BACKEND_CORS_ORIGINS", "").split(",") if origin.strip())
    for origin in origins:
        try:
            url = urlsplit(origin)
            valid = (
                url.scheme in {"http", "https"} and bool(url.hostname) and url.username is None
                and not (url.path or url.query or url.fragment) and not url.netloc.endswith(":")
                and url.port != 0 and not any(char.isspace() or char in "*?#\\" for char in origin)
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("BACKEND_CORS_ORIGINS должен содержать точные HTTP(S) origins через запятую.")

    mode = values.get("BACKEND_LANGUAGE_MODE", "disabled").strip().lower()
    if mode not in {"disabled", "demo"}:
        raise ValueError("BACKEND_LANGUAGE_MODE должен иметь значение disabled или demo.")
    level = values.get("BACKEND_LOG_LEVEL", "info").strip().lower()
    if level not in {"critical", "error", "warning", "info", "debug"}:
        raise ValueError("Укажите допустимое значение BACKEND_LOG_LEVEL.")
    access_log = values.get("BACKEND_ACCESS_LOG", "true").strip().lower()
    if access_log not in {"true", "false"}:
        raise ValueError("BACKEND_ACCESS_LOG должен иметь значение true или false.")

    return BackendSettings(host, port, origins, mode, level, access_log == "true")
