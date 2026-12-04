"""Verify Discord bot credentials, server membership, and required permissions."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import httpx
from dotenv import load_dotenv

API_BASE = "https://discord.com/api/v10"

PERM_FLAGS = {
    "ADMINISTRATOR": 1 << 3,
    "MANAGE_CHANNELS": 1 << 4,
    "VIEW_CHANNEL": 1 << 10,
    "SEND_MESSAGES": 1 << 11,
    "EMBED_LINKS": 1 << 14,
    "ATTACH_FILES": 1 << 15,
    "READ_MESSAGE_HISTORY": 1 << 16,
    "MANAGE_WEBHOOKS": 1 << 29,
}


def compute_permissions(guild_id: str, member_role_ids: list[str], guild_roles: list[dict]) -> int:
    role_map = {str(r["id"]): int(r["permissions"]) for r in guild_roles}
    perms = role_map.get(str(guild_id), 0)  # @everyone role has id == guild_id
    for rid in member_role_ids:
        perms |= role_map.get(str(rid), 0)
    if perms & PERM_FLAGS["ADMINISTRATOR"]:
        return ~0
    return perms


def main() -> int:
    project_root = Path(__file__).resolve().parent.parent
    load_dotenv(project_root / ".env")

    token = os.getenv("DISCORD_BOT_TOKEN", "").strip()
    guild_id = os.getenv("DISCORD_GUILD_ID", "").strip()

    if not token:
        print("ERROR: DISCORD_BOT_TOKEN is missing in .env")
        return 1
    if not guild_id or not guild_id.isdigit():
        print("ERROR: DISCORD_GUILD_ID is missing or not a numeric Discord ID in .env")
        return 1

    headers = {"Authorization": f"Bot {token}"}

    with httpx.Client(base_url=API_BASE, headers=headers, timeout=15.0) as client:
        me_resp = client.get("/users/@me")
        if me_resp.status_code == 401:
            print("ERROR: Bot token was rejected (401 Unauthorized). Check that you copied the Bot Token, not the Client Secret.")
            return 1
        me_resp.raise_for_status()
        me = me_resp.json()
        bot_id = me["id"]
        bot_tag = f"{me.get('username')}#{me.get('discriminator', '0')}"
        print(f"OK Bot authenticated: {bot_tag} (ID: {bot_id})")

        guild_resp = client.get(f"/guilds/{guild_id}")
        if guild_resp.status_code in (403, 404):
            print(
                f"ERROR: Cannot access server {guild_id} (HTTP {guild_resp.status_code}). "
                "Make sure the Server ID is right and you invited the bot to that server."
            )
            return 1
        guild_resp.raise_for_status()
        guild = guild_resp.json()
        print(f"OK Server reachable: {guild['name']} (ID: {guild['id']})")

        channels_resp = client.get(f"/guilds/{guild_id}/channels")
        channels_resp.raise_for_status()
        channels = channels_resp.json()
        categories = [c for c in channels if c.get("type") == 4]
        text_channels = [c for c in channels if c.get("type") == 0]
        print(f"OK Existing channels: {len(categories)} categories, {len(text_channels)} text channels")

        member_resp = client.get(f"/guilds/{guild_id}/members/{bot_id}")
        roles_resp = client.get(f"/guilds/{guild_id}/roles")
        if member_resp.status_code == 200 and roles_resp.status_code == 200:
            member = member_resp.json()
            roles = roles_resp.json()
            perms = compute_permissions(guild_id, member.get("roles", []), roles)
            is_admin = bool(perms & PERM_FLAGS["ADMINISTRATOR"])
            missing = [
                name
                for name, bit in PERM_FLAGS.items()
                if name != "ADMINISTRATOR" and not (perms & bit)
            ]
            if is_admin:
                print("OK Permissions: Administrator (all permissions granted)")
            elif not missing:
                print("OK Permissions: All required permissions granted")
            else:
                print(f"WARN Missing permissions: {', '.join(missing)}")
                return 2
        else:
            print("WARN Could not inspect role permissions directly; will verify on first action.")

    return 0


if __name__ == "__main__":
    sys.exit(main())
