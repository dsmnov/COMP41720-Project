#!/usr/bin/env bash
set -euo pipefail

pf_pids=()
start_port_forward() {
  local name="$1"
  local svc="$2"
  local mapping="$3"

  echo "  Starting port-forward ($name): svc/$svc $mapping"
  kubectl -n trainsim port-forward "svc/$svc" "$mapping" >/dev/null 2>&1 &
  pf_pids+=("$!")
}

cleanup() {
  for pid in "${pf_pids[@]:-}"; do
    kill "$pid" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

docker build -t station:dev ./station
docker build -t train:dev ./train
docker build -t web_viewer:dev ./web_viewer
docker build -t bootstrap_service:dev ./bootstrap_service

kubectl create namespace trainsim --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "rabbitmq-secret.yaml"

kubectl apply -f "k8s.yaml"

sleep 15

start_port_forward "pf-rabbitmq" "rabbitmq" "5672:5672"
sleep 2
start_port_forward "pf-web-viewer" "web-viewer" "15000:15000"
sleep 2

open "http://localhost:15000/" >/dev/null 2>&1 || true

if [[ -f "./track_viewer/app.py" ]]; then
  export RABBITMQ_HOST="localhost"
  export RABBITMQ_USER="train_sim"
  export RABBITMQ_PASS="superSecretPassword"
  export RABBITMQ_VHOST="/"
  python3 "./track_viewer/app.py" &
  sleep 1
else
  echo "NOTE: pygame viewer not found at ./track_viewer/app.py"
fi

wait