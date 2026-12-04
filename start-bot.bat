@echo off
cd /d "%~dp0"
echo Starting Discord Feed Hub (slash commands + bookmarks + exact 8AM/8PM & Hot Radar scheduler)...
echo Press Ctrl+C to stop.
uv run python -m feedhub.bot --with-scheduler
pause
