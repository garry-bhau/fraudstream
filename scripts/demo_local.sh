#!/usr/bin/env bash
# The demo without Docker. Uses the small in-repo stand-ins for Firestore and Pub/Sub.
set -euo pipefail
cd "$(dirname "$0")/.."

export GOOGLE_CLOUD_PROJECT=fraudstream-local
export FIRESTORE_EMULATOR_HOST=localhost:${FIRESTORE_PORT:-8080}
export PUBSUB_EMULATOR_HOST=localhost:${PUBSUB_PORT:-8085}
API_PORT=${API_PORT:-8000}
PY=.venv/bin/python

rm -rf run && mkdir -p run
pids=()
stop() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap stop EXIT

PYTHONPATH=tests $PY -m fakes.servers --firestore-port "${FIRESTORE_EMULATOR_HOST#*:}" \
  --pubsub-port "${PUBSUB_EMULATOR_HOST#*:}" >run/emulators.log 2>&1 &
pids+=($!)
$PY -m pipeline.local_setup --project "$GOOGLE_CLOUD_PROJECT"
$PY -m uvicorn --factory api.app:create_app --port "$API_PORT" --no-access-log >run/api.log 2>&1 &
pids+=($!)
$PY -m pipeline.main --project "$GOOGLE_CLOUD_PROJECT" --out run/warehouse >run/pipeline.log 2>&1 &
pids+=($!)

$PY -m generator.demo --url "http://localhost:$API_PORT" --project "$GOOGLE_CLOUD_PROJECT" "$@" &
demo=$!

# Stop at once if a service dies, instead of waiting for results that will never come.
wait -n -p finished "$demo" "${pids[@]}" && status=0 || status=$?
if [[ $finished != "$demo" ]]; then
  echo "A service stopped early. Last lines of each log:" >&2
  tail -n 15 run/*.log >&2
  kill "$demo" 2>/dev/null || true
  exit 1
fi
exit "$status"
