#!/usr/bin/env bash
set -euo pipefail

docker compose -f docker-compose-ci.yml up --quiet-pull -d

for _ in $(seq 1 90); do
  if curl -sf http://localhost:8265/api/version >/dev/null; then
    echo "Ray dashboard ready on http://localhost:8265"
    exit 0
  fi
  sleep 2
done

docker compose -f docker-compose-ci.yml logs
echo "Ray dashboard did not start within 180 seconds" >&2
exit 1
