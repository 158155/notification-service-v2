FROM cr.yandex/mirror/library/python:3.12-slim

# uv с той же минорной версией, что стоит локально (uv.lock собран ею)
COPY --from=ghcr.io/astral-sh/uv:0.11.11 /uv /uvx /bin/

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Зависимости отдельным слоем: кешируется, пока не изменился uv.lock
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Код + то, что нужно в рантайме: миграции и правила маршрутизации.
# Dest обязателен с именем каталога: COPY dir ./ копирует СОДЕРЖИМОЕ dir
# в корень, расплющивая структуру (migrations/env.py оказался бы в /app).
COPY src ./src
COPY alembic.ini ./
COPY migrations ./migrations
COPY config ./config
RUN uv sync --frozen --no-dev

# Не-root: образу достаточно чтения /app
RUN useradd -m appuser
USER appuser
