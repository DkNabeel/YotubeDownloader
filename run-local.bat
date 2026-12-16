@echo off
setlocal
cd /d "%~dp0"

echo [1/4] Checking required tools...
where python >nul 2>nul || (echo ERROR: Python 3.13+ is required. & exit /b 1)
where node >nul 2>nul || (echo ERROR: Node.js 22.22+, 24.15+, or 26+ is required. & exit /b 1)
where pnpm >nul 2>nul || (echo ERROR: pnpm is required. Install it with: npm install -g pnpm@12.6.0 & exit /b 1)

echo [2/4] Preparing Python environment...
if not exist ".venv\Scripts\python.exe" python -m venv .venv
if errorlevel 1 exit /b 1
call ".venv\Scripts\activate.bat"
python -m pip install --upgrade pip
if errorlevel 1 exit /b 1
python -m pip install -r requirements.txt
if errorlevel 1 exit /b 1

echo [3/4] Installing and building the frontend...
cd /d "%~dp0ui"
pnpm install --frozen-lockfile
if errorlevel 1 exit /b 1
pnpm run build
if errorlevel 1 exit /b 1

echo [4/4] Starting DKDownloader...
cd /d "%~dp0"
where ffmpeg >nul 2>nul
if errorlevel 1 echo WARNING: FFmpeg was not found on PATH. Separate audio/video merging may fail. Install FFmpeg and reopen the terminal.
echo Open http://127.0.0.1:8081
python app\main.py
