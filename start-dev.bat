@echo off
setlocal
cd /d "%~dp0"

echo ============================================
echo  Distributed OCR - Local Dev Startup
echo ============================================

echo.
echo [1/4] Checking Docker...
docker info >nul 2>&1
if errorlevel 1 (
    echo ERROR: Docker Desktop is not running. Please start Docker Desktop and try again.
    pause
    exit /b 1
)

echo [2/4] Starting Kafka broker...
docker compose up -d
if errorlevel 1 (
    echo ERROR: Failed to start Kafka via docker compose.
    pause
    exit /b 1
)

echo [3/4] Building ocr-worker Docker image...
docker build -t ocr-worker ./worker
if errorlevel 1 (
    echo ERROR: Failed to build ocr-worker image.
    pause
    exit /b 1
)

echo [4/4] Launching Worker, FastAPI Gateway, and React Frontend...

REM Remove any leftover local worker container with the same name
docker rm -f ocr-worker-local >nul 2>&1

start "OCR Worker (Docker)" cmd /k "docker run --rm --name ocr-worker-local --cpus=1 --memory=2g -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:29092 -e WORKER_ID=cluster-1-w1 -e CLUSTER_ID=cluster-1 -e IDLE_TIMEOUT_SECONDS=0 ocr-worker"

start "FastAPI Gateway (8000)" cmd /k "cd /d "%~dp0gateway" && uvicorn main:app --reload --port 8000"

start "React Frontend (5173)" cmd /k "cd /d "%~dp0frontend" && npm run dev"

echo.
echo All services launched!
echo   - Frontend UI:  http://localhost:5173
echo   - FastAPI Docs: http://localhost:8000/docs
echo   - Stop Docker:  run stop-dev.bat
echo.
endlocal
