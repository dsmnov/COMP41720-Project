@echo off
setlocal enabledelayedexpansion

docker build -t station:dev .\station
docker build -t train:dev .\train
docker build -t web_viewer:dev .\web_viewer
docker build -t bootstrap_service:dev .\bootstrap_service

kubectl create namespace trainsim --dry-run=client -o yaml | kubectl apply -f - || exit /b 1
kubectl apply -f "rabbitmq-secret.yaml" || exit /b 1

kubectl apply -f "k8s.yaml" || exit /b 1

timeout /t 15 >nul

start "pf-rabbitmq" cmd /c "kubectl -n trainsim port-forward svc/rabbitmq 5672:5672"
timeout /t 2 >nul
start "pf-web-viewer" cmd /c "kubectl -n trainsim port-forward svc/web-viewer 15000:15000"
timeout /t 2 >nul

start "" "http://localhost:15000/"

if exist ".\track_viewer\app.py" (
  start "pygame-viewer" cmd /c "set RABBITMQ_HOST=localhost&& set RABBITMQ_USER=train_sim&& set RABBITMQ_PASS=superSecretPassword&& set RABBITMQ_VHOST=/&& python .\track_viewer\app.py"
  timeout /t 1 >nul
) else (
  echo NOTE: pygame viewer not found at .\track_viewer\app.py
)

exit /b 0
exit /b 0