"""429-safe Discord REST client for server provisioning and webhook persona delivery."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
from pathlib import Path
from typing import Any

import httpx

logger = logging.getLogger("feedhub.discord")

API_BASE = "https://discord.com/api/v10"
WEBHOOK_NAME = "FeedBot"
TRANSIENT_ERRORS = (httpx.TransportError, OSError)
DEFAULT_DISCORD_TIMEOUT = httpx.Timeout(connect=10.0, read=20.0, write=15.0, pool=10.0)


class DiscordREST:
    def __init__(self, bot_token: str | None = None, guild_id: str | None = None) -> None:
        self.bot_token = (bot_token or os.getenv("DISCORD_BOT_TOKEN", "")).strip()
        self.guild_id = (guild_id or os.getenv("DISCORD_GUILD_ID", "")).strip()

    def _auth_headers(self) -> dict[str, str]:
        if not self.bot_token:
            raise RuntimeError("DISCORD_BOT_TOKEN is not configured")
        return {"Authorization": f"Bot {self.bot_token}"}

    async def _request_with_retry(
        self,
        client: httpx.AsyncClient,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        max_retries: int = 5,
        base_backoff: float = 1.5,
        max_backoff: float = 20.0,
    ) -> httpx.Response:
        last_resp: httpx.Response | None = None
        for attempt in range(max_retries):
            try:
                resp = await client.request(method, url, headers=headers, json=json_body)
            except TRANSIENT_ERRORS as exc:
                if attempt < max_retries - 1:
                    delay = min(base_backoff * (2 ** attempt) + random.uniform(0.0, 0.4), max_backoff)
                    logger.warning(
                        "Discord %s transient error (attempt %d/%d): %s; retrying in %.2fs",
                        method,
                        attempt + 1,
                        max_retries,
                        exc,
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                raise
            last_resp = resp
            if resp.status_code == 429:
                if attempt >= max_retries - 1:
                    resp.raise_for_status()
                retry_after = 1.5
                try:
                    retry_after = float(resp.json().get("retry_after", 1.5))
                except Exception:
                    pass
                await asyncio.sleep(min(retry_after + 0.25, 10.0))
                continue
            if resp.status_code >= 500 and attempt < max_retries - 1:
                delay = min(base_backoff * (2 ** attempt), max_backoff)
                await asyncio.sleep(delay)
                continue
            resp.raise_for_status()
            return resp
        assert last_resp is not None
        last_resp.raise_for_status()
        return last_resp

    async def post_webhook(
        self,
        client: httpx.AsyncClient,
        webhook_url: str,
        *,
        username: str,
        embeds: list[dict],
        content: str | None = None,
        avatar_url: str | None = None,
    ) -> None:
        payload: dict[str, Any] = {"username": username[:80], "embeds": embeds[:10]}
        if avatar_url:
            payload["avatar_url"] = avatar_url
        if content:
            payload["content"] = content[:2000]
        await self._request_with_retry(client, "POST", webhook_url, json_body=payload)

    async def resolve_webhooks(self, client: httpx.AsyncClient, state_dir: Path) -> dict[str, str]:
        """Resolve per-channel webhooks from Discord API (if bot token present) or local cache/env."""
        # 1. If bot token + guild_id are set, fetch/ensure directly via Discord API (works cleanly in GitHub Actions!)
        if self.bot_token and self.guild_id:
            headers = self._auth_headers()
            ch_resp = await self._request_with_retry(
                client, "GET", f"{API_BASE}/guilds/{self.guild_id}/channels", headers=headers
            )
            wh_resp = await self._request_with_retry(
                client, "GET", f"{API_BASE}/guilds/{self.guild_id}/webhooks", headers=headers
            )
            ch_id_to_name = {
                c["id"]: c["name"].strip().lower()
                for c in ch_resp.json()
                if c.get("type") == 0
            }
            webhooks: dict[str, str] = {}
            for wh in wh_resp.json():
                if wh.get("name") == WEBHOOK_NAME and wh.get("token"):
                    cname = ch_id_to_name.get(wh.get("channel_id"))
                    if cname:
                        webhooks[cname] = f"{API_BASE}/webhooks/{wh['id']}/{wh['token']}"
            return webhooks

        # 2. Fallback to local state/webhooks.json
        wh_file = state_dir / "webhooks.json"
        if wh_file.exists():
            return json.loads(wh_file.read_text(encoding="utf-8"))
        return {}

    async def provision_from_config(
        self,
        config: dict[str, Any],
        state_dir: Path,
        dry_run: bool = False,
    ) -> tuple[dict[str, Any], dict[str, str], list[str]]:
        if not self.bot_token or not self.guild_id:
            raise RuntimeError("DISCORD_BOT_TOKEN and DISCORD_GUILD_ID are required for provisioning")

        headers = self._auth_headers()
        logs: list[str] = []
        server_map: dict[str, Any] = {"guild_id": self.guild_id, "categories": {}, "channels": {}}
        webhooks_map: dict[str, str] = {}

        async with httpx.AsyncClient(timeout=DEFAULT_DISCORD_TIMEOUT) as client:
            ch_resp = await self._request_with_retry(
                client, "GET", f"{API_BASE}/guilds/{self.guild_id}/channels", headers=headers
            )
            existing = ch_resp.json()
            existing_cats = {c["name"].strip().lower(): c for c in existing if c.get("type") == 4}
            existing_texts = [c for c in existing if c.get("type") == 0]

            existing_whs_by_ch: dict[str, dict] = {}
            if not dry_run:
                wh_resp = await self._request_with_retry(
                    client, "GET", f"{API_BASE}/guilds/{self.guild_id}/webhooks", headers=headers
                )
                for wh in wh_resp.json():
                    if wh.get("name") == WEBHOOK_NAME and wh.get("token"):
                        existing_whs_by_ch[wh["channel_id"]] = wh

            for cat_pos, cat in enumerate(config.get("categories", [])):
                cat_name = cat["name"]
                cat_obj = existing_cats.get(cat_name.strip().lower())
                if cat_obj:
                    cat_id = cat_obj["id"]
                    logs.append(f"[KEEP] Category: {cat_name}")
                elif dry_run:
                    cat_id = f"dry-cat-{cat_pos}"
                    logs.append(f"[PLAN] Create category: {cat_name}")
                else:
                    created = await self._request_with_retry(
                        client,
                        "POST",
                        f"{API_BASE}/guilds/{self.guild_id}/channels",
                        headers=headers,
                        json_body={"name": cat_name, "type": 4, "position": cat_pos},
                    )
                    cat_obj = created.json()
                    cat_id = cat_obj["id"]
                    logs.append(f"[CREATE] Category: {cat_name}")

                server_map["categories"][cat_name] = cat_id

                for ch_pos, ch in enumerate(cat.get("channels", [])):
                    ch_name = ch["name"].strip().lower().replace(" ", "-")
                    ch_topic = ch.get("topic", "")
                    want_webhook = ch.get("webhook", True)

                    match = next(
                        (c for c in existing_texts if c["name"].strip().lower() == ch_name and c.get("parent_id") == cat_id),
                        None,
                    ) or next((c for c in existing_texts if c["name"].strip().lower() == ch_name), None)

                    if match:
                        ch_id = match["id"]
                        if (match.get("topic") or "") != ch_topic or match.get("parent_id") != cat_id:
                            if dry_run:
                                logs.append(f"  [PLAN] Update #{ch_name}")
                            else:
                                await self._request_with_retry(
                                    client,
                                    "PATCH",
                                    f"{API_BASE}/channels/{ch_id}",
                                    headers=headers,
                                    json_body={"topic": ch_topic, "parent_id": cat_id},
                                )
                                logs.append(f"  [UPDATE] #{ch_name}")
                        else:
                            logs.append(f"  [KEEP] #{ch_name}")
                    elif dry_run:
                        ch_id = f"dry-ch-{cat_pos}-{ch_pos}"
                        logs.append(f"  [PLAN] Create #{ch_name}")
                    else:
                        created_ch = await self._request_with_retry(
                            client,
                            "POST",
                            f"{API_BASE}/guilds/{self.guild_id}/channels",
                            headers=headers,
                            json_body={
                                "name": ch_name,
                                "type": 0,
                                "parent_id": cat_id,
                                "topic": ch_topic,
                                "position": ch_pos,
                            },
                        )
                        ch_obj = created_ch.json()
                        ch_id = ch_obj["id"]
                        existing_texts.append(ch_obj)
                        logs.append(f"  [CREATE] #{ch_name}")

                    server_map["channels"][ch_name] = {"id": ch_id, "category": cat_name, "topic": ch_topic}

                    if want_webhook and not dry_run:
                        wh = existing_whs_by_ch.get(ch_id)
                        if not wh:
                            mk_wh = await self._request_with_retry(
                                client,
                                "POST",
                                f"{API_BASE}/channels/{ch_id}/webhooks",
                                headers=headers,
                                json_body={"name": WEBHOOK_NAME},
                            )
                            wh = mk_wh.json()
                            logs.append(f"    [CREATE] Webhook for #{ch_name}")
                        webhooks_map[ch_name] = f"{API_BASE}/webhooks/{wh['id']}/{wh['token']}"

        if not dry_run:
            state_dir.mkdir(parents=True, exist_ok=True)
            (state_dir / "server_map.json").write_text(json.dumps(server_map, indent=2), encoding="utf-8")
            (state_dir / "webhooks.json").write_text(json.dumps(webhooks_map, indent=2), encoding="utf-8")

        return server_map, webhooks_map, logs
