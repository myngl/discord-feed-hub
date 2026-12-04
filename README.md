# Discord Feed Hub

Personal automated Discord server hub for **News (Local/National + World)**, **Tech & Cyber (AI, CVEs, Scene/Piracy, GitHub OSS)**, **Astronomy & Science**, **Games (ZZZ, Genshin, Valorant + `/add-game`)**, **Anime & Manga**, and **Pop Culture & Memes**.

## Architecture (Hybrid Mode — $0, No Card Required)
- **8 AM & 8 PM Waves (`--mode wave`):** Pulls all configured sources, filters by score, deduplicates via SQLite, posts rich embeds with per-channel webhook personas, and posts a unified `#daily-digest`.
- **Hot Radar (`--mode hot`):** Silently tracks comment-weighted interactions/hour normalized per source (`>= 3.0×` baseline) + cross-outlet RSS spikes + PH earthquake/typhoon alerts and auto-promotes breaking items to `#hot-now`.
- **Interactive Bot (`feedhub/bot.py`):** Lightweight local `discord.py` bot (~50 MB RAM, ~0% idle CPU) for `/add-game`, `/add-topic`, `/add-feed`, `/remove-channel`, `/refresh-now`, `/hot-check`, `/status`, and 🔖 `#saved-bookmarks`.
- **24/7 Cloud Waves (`.github/workflows/`):** GitHub Actions runs 8 AM / 8 PM waves and Hot Radar even when your PC is off.

## Quickstart
1. Copy `.env.example` to `.env` and fill `DISCORD_BOT_TOKEN` and `DISCORD_GUILD_ID`.
2. Verify bot connection & permissions:
   ```powershell
   uv run python scripts/verify_connection.py
   ```
3. Auto-create all categories, channels, and webhooks on your blank Discord server:
   ```powershell
   uv run python scripts/provision_server.py
   ```
4. Test a dry-run wave (no messages sent):
   ```powershell
   uv run python -m feedhub.runner --mode wave --dry-run
   ```
5. Run the local slash-command + bookmark bot:
   ```powershell
   .\start-bot.bat
   ```
   *(Optional silent auto-start on Windows boot: `powershell -ExecutionPolicy Bypass -File scripts\install_autostart.ps1`)*

## 24/7 GitHub Actions Setup
1. Push this folder to a GitHub repo (private or public).
2. In GitHub **Settings → Secrets and variables → Actions**, add:
   - `DISCORD_BOT_TOKEN`
   - `DISCORD_GUILD_ID`
   - *(Optional)* `NASA_API_KEY` (free key from `api.nasa.gov`)
3. Enable GitHub Actions — `scheduled-waves.yml` (8 AM & 8 PM PH) and `hot-radar.yml` start automatically.
