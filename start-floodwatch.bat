@echo off
setlocal
cd /d %~dp0
if not exist .venv (
  echo Run setup-floodwatch.bat first.
  pause
  exit /b 1
)
call .venv\Scripts\activate.bat
echo FloodWatch dashboard: http://localhost:8002
echo Press Ctrl+C to stop.
python -m uvicorn app.main:app --host 127.0.0.1 --port 8002
pause
