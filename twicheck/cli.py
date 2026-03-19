from __future__ import annotations

import argparse
import asyncio
import logging

from .config import load_config
from .logging_utils import setup_logging


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Twitter account alive checker")
    parser.add_argument(
        "-c",
        "--config",
        default="checker.toml",
        help="Path to TOML config (default: checker.toml)",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    from .checker import run_checker

    config = load_config(args.config)
    setup_logging(config.app.log_level)
    logging.getLogger("twitter").setLevel(logging.CRITICAL)

    return asyncio.run(run_checker(config))


if __name__ == "__main__":
    raise SystemExit(main())
