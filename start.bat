@echo off
setlocal
cd /d "%~dp0"

echo.
echo ========================================
echo        DKdownloader - Local Start
echo ========================================
echo.

echo [1/2] Building the web interface...
pushd ui
call pnpm build
if errorlevel 1 goto build_failed
popd

echo.
echo [2/2] Starting DKdownloader...
echo Open http://localhost:8081 in your browser.
echo Keep this window open while using DKdownloader.
echo.
call uv run --python 3.13 python app/main.py
goto end

:build_failed
popd
echo.
echo Frontend build failed. Check the error above.
pause
goto end

:end
endlocal
