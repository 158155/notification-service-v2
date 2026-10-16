import logging
import sys

import structlog
from structlog.types import Processor

from ns.config import get_settings


def _shared_processors() -> list[Processor]:
    """
    Процессоры, которые выполняются ДО финального рендера.
    Работают одинаково для JSON и console, поэтому structlog-поля
    (level, timestamp, event, logger, request_id, user_id, ...) доступны
    в обоих форматах.
    """
    return [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]


def _build_renderer() -> Processor:
    """JSON для прода и CI, цветной текст для локальной отладки."""
    if get_settings().log_format == "console":
        return structlog.dev.ConsoleRenderer(colors=True)
    return structlog.processors.JSONRenderer()


def setup_logging() -> None:
    """
    Единая точка настройки логирования.

    Делает две вещи:
    1. structlog.configure — как работают structlog-логгеры в нашем коде.
    2. logging.basicConfig — чтобы stdlib-логи (uvicorn, sqlalchemy, alembic)
       шли через тот же форматтер и попадали в тот же stdout.

    Вызывать ОДИН раз при старте приложения (в lifespan).
    """
    shared = _shared_processors()
    renderer = _build_renderer()

    # --- structlog ---
    structlog.configure(
        processors=[
            *shared,
            # ProcessorFormatter.wrap_for_formatter — мост в stdlib-обработчик.
            # Нужен, чтобы structlog-логи проходили через stdlib-хендлеры
            # (там сидит наш форматтер и фильтры).
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    # --- stdlib ---
    # Один handler на всё: и structlog, и stdlib-логи (uvicorn/sqlalchemy)
    # проходят через него. Формат — тот же, что мы выбрали выше.
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,  # обработка НЕ-structlog логов (uvicorn, sqlalchemy)
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()  # убираем дефолтный хендлер uvicorn
    root.addHandler(handler)
    root.setLevel(get_settings().log_level.upper())

    # Убираем шум от библиотек, если их логов слишком много.
    # INFO от uvicorn.access нам полезен (middleware потом заменит),
    # поэтому НЕ глушим его.
    logging.getLogger("uvicorn.error").setLevel(get_settings().log_level.upper())
    logging.getLogger("uvicorn.access").setLevel(get_settings().log_level.upper())
    # Перехватываем uvicorn-логгеры. У них propagate=False и свои handlers,
    # поэтому без этого uvicorn пишет сырым текстом мимо structlog.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
        lg.setLevel(get_settings().log_level.upper())


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """
    Получить логгер. В модулях: logger = get_logger(__name__).

    Возвращает BoundLogger — у него методы info/warning/error/debug
    принимают keyword-аргументы, которые попадают в JSON как поля.
    """
    return structlog.get_logger(name)
