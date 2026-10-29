# uv run python -m ns.consumers.consumer_main

from __future__ import annotations

import asyncio

from ns.config import get_settings
from ns.consumers.consumer import create_consumer_app


def main() -> None:
    app = create_consumer_app(settings=get_settings())
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
