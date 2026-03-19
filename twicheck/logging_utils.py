from __future__ import annotations

import importlib
import logging


def setup_logging(level: str) -> None:
    try:
        rich_logging = importlib.import_module("rich.logging")
        rich_handler_cls = getattr(rich_logging, "RichHandler")

        handlers = [
            rich_handler_cls(
                show_path=False,
                rich_tracebacks=True,
                tracebacks_show_locals=False,
            )
        ]
    except Exception:  # noqa: BLE001
        handlers = [logging.StreamHandler()]

    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(message)s",
        handlers=handlers,
    )
