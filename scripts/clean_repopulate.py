"""Purge recent bot messages across feed channels, reset seen DB, and run a fresh enriched wave."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import httpx
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from feedhub.discord_api import API_BASE, DiscordREST
from feedhub.runner import run_wave


async def purge_bot_messages() -> int:
    rest = DiscordREST()
    headers = rest._auth_headers()
    map_path = PROJECT_ROOT / "state" / "server_map.json"
    if not map_path.exists():
        return 0
    smap = json.loads(map_path.read_text(encoding="utf-8"))
    deleted = 0

    async with httpx.AsyncClient(timeout=20.0) as client:
        for ch_name, meta in smap.get("channels", {}).items():
            if ch_name in ("bot-commands", "saved-bookmarks"):
                continue
            ch_id = meta["id"]
            resp = await rest._request_with_retry(
                client, "GET", f"{API_BASE}/channels/{ch_id}/messages?limit=30", headers=headers
            )
            msgs = resp.json()
            ids = [m["id"] for m in msgs if m.get("webhook_id") or m.get("author", {}).get("bot")]
            if len(ids) >= 2:
                await rest._request_with_retry(
                    client,
                    "POST",
                    f"{API_BASE}/channels/{ch_id}/messages/bulk-delete",
                    headers=headers,
                    json_body={"messages": ids},
                )
                deleted += len(ids)
            elif len(ids) == 1:
                await rest._request_with_retry(
                    client,
                    "DELETE",
                    f"{API_BASE}/channels/{ch_id}/messages/{ids[0]}",
                    headers=headers,
                )
                deleted += 1
            await asyncio.sleep(0.25)
    return deleted


async def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    removed = await purge_bot_messages()
    print(f"Cleared {removed} old initial messages.")
    for fname in ("feedhub.db", "feedhub.db-shm", "feedhub.db-wal"):
        p = PROJECT_ROOT / "state" / fname
        if p.exists():
            p.unlink()
    res = await run_wave(dry_run=False)
    print(
        f"[WAVE] done in {res['duration_sec']}s | fetched={res['fetched']} "
        f"posted={res['posted']} dupes={res['skipped_dupes']} | errors={len(res['errors'])}"
    )
    for err in res["errors"][:5]:
        print(f"WARN: {err}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
