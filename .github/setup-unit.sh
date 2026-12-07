#!/usr/bin/env bash
set -euo pipefail

docker compose -f docker-compose-ci.yml up --quiet-pull -d

until curl -sf http://localhost:8265/api/version >/dev/null; do sleep 2; done
echo "Ray dashboard ready on http://localhost:8265"
