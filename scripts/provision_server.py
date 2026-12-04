"""Idempotently provision Discord categories, channels, and webhooks from config.yaml."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from feedhub.config_store import ConfigStore
from feedhub.discord_api import DiscordREST


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(description="Provision Discord server structure from config.yaml")
    parser.add_argument("--config", default="config.yaml", help="Config YAML path relative to project root")
    parser.add_argument("--dry-run", action="store_true", help="Preview changes without modifying Discord")
    args = parser.parse_args()

    store = ConfigStore(PROJECT_ROOT / args.config)
    rest = DiscordREST()
    _, webhooks, logs = asyncio.run(
        rest.provision_from_config(store.load(), PROJECT_ROOT / "state", dry_run=args.dry_run)
    )
    for line in logs:
        print(line)
    if not args.dry_run:
        print(f"Provision complete: {len(webhooks)} webhooks ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
