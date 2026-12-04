@echo off
cd /d "%~dp0"
echo Starting Discord Feed Hub (Hybrid slash-command + bookmark bot)...
echo Press Ctrl+C to stop.
uv run python -m feedhub.bot
pause
