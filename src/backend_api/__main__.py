"""Запуск локального Backend API."""

import uvicorn

from .app import create_app
from .config import load_backend_settings


def main() -> None:
    settings = load_backend_settings()
    uvicorn.run(
        create_app(settings), host=settings.host, port=settings.port, workers=1,
        log_level=settings.log_level, access_log=settings.access_log,
    )


if __name__ == "__main__":
    main()
