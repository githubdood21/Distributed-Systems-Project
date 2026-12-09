@echo off
setlocal
cd /d "%~dp0"

echo Stopping local OCR worker container...
docker rm -f ocr-worker-local >nul 2>&1

echo Stopping Kafka broker...
docker compose down

echo Done. Close the FastAPI and React terminal windows if they are still open.
endlocal
