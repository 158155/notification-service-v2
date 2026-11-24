"""Операторский повтор failed-доставок после восстановления шлюза.

DB-centric replay: failed -> pending, attempts=0, next_attempt_at=now().
Публиковать ничего не нужно: poller работающего consumer'а сам заберёт
pending в течение worker_poll_interval_seconds.

Guards внутри DeliveryRepository.requeue_failed: уведомление живо
(родитель не FAILED, expires_at не истёк), устройство активно — постоянные
ошибки (погашенное устройство) не воскрешаются.

По умолчанию dry-run: показывает кандидатов, ничего не меняя. Для выполнения
--apply. Запуск из корня репозитория (настройки читаются из .env):

    uv run python -m scripts.requeue_failed                          # dry-run, все каналы
    uv run python -m scripts.requeue_failed --channel push_android --since-minutes 60
    uv run python -m scripts.requeue_failed --channel push_android --apply
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import UTC, datetime, timedelta

from ns.config import get_settings
from ns.db.engine import create_engine, create_session_factory
from ns.db.models import DeliveryChannel
from ns.repositories.delivery import DeliveryRepository

PRINT_IDS_LIMIT = 20


async def run(
    channel: DeliveryChannel | None,
    since_minutes: int | None,
    limit: int,
    apply: bool,
) -> None:
    settings = get_settings()
    engine = create_engine(settings)
    failed_since = (
        datetime.now(UTC) - timedelta(minutes=since_minutes) if since_minutes is not None else None
    )
    try:
        async with create_session_factory(engine)() as session:
            ids = await DeliveryRepository(session).requeue_failed(
                channel=channel,
                failed_since=failed_since,
                limit=limit,
                dry_run=not apply,
            )
            if apply:
                await session.commit()

            mode = "APPLY" if apply else "DRY-RUN"
            print(f"{mode}: кандидатов {len(ids)} (лимит {limit})")
            for delivery_id in ids[:PRINT_IDS_LIMIT]:
                print(f"  delivery_id={delivery_id}")
            if len(ids) > PRINT_IDS_LIMIT:
                print(f"  ... и ещё {len(ids) - PRINT_IDS_LIMIT}")
            if not apply and ids:
                print("ничего не изменено; для сброса повторите с --apply")
            if apply and ids:
                print("доставки pending; их подхватит poller работающего consumer'а")
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Операторский повтор failed-доставок (по умолчанию dry-run)"
    )
    parser.add_argument(
        "--channel",
        choices=[c.value for c in DeliveryChannel],
        default=None,
        help="только этот канал (по умолчанию все)",
    )
    parser.add_argument(
        "--since-minutes",
        type=int,
        default=None,
        help="окно: только отказы за последние N минут (по updated_at)",
    )
    parser.add_argument("--limit", type=int, default=500, help="максимум строк за запуск")
    parser.add_argument(
        "--apply",
        action="store_true",
        help="выполнить сброс (без флага — dry-run)",
    )
    args = parser.parse_args()
    channel = DeliveryChannel(args.channel) if args.channel else None
    asyncio.run(run(channel, args.since_minutes, args.limit, args.apply))


if __name__ == "__main__":
    main()
