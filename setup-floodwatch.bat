@echo off
setlocal
cd /d %~dp0
echo ============================================
echo  FloodWatch setup
echo ============================================
where python >nul 2>nul
if errorlevel 1 (
  echo Python was not found. Install Python 3.11 or newer from python.org,
  echo tick "Add python.exe to PATH", then run this again.
  pause
  exit /b 1
)
if not exist .venv (
  echo Creating virtual environment...
  python -m venv .venv
)
call .venv\Scripts\activate.bat
echo Installing requirements (this can take a few minutes)...
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
if errorlevel 1 (
  echo Requirement install failed. Check your internet connection and retry.
  pause
  exit /b 1
)
echo.
echo Setting up the PostgreSQL warehouse (database: floodwatch).
echo If PostgreSQL is not installed or you skip this, FloodWatch uses
echo a local SQLite file instead and everything still works.
python scripts\init_db.py
echo.
echo Seeding the shipped real sample data so the dashboard works offline...
python -m pipeline.cli seed-sample
echo.
echo Setup complete. Double-click start-floodwatch.bat, then open
echo http://localhost:8002
pause
