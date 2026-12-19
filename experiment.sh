#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-kafka-analytics-$(date +%s)}"
echo "compose_project=$COMPOSE_PROJECT_NAME"
docker compose up -d --build streams
docker compose run --rm -T --no-deps generator
echo "Cleanup: COMPOSE_PROJECT_NAME=$COMPOSE_PROJECT_NAME docker compose down -v"
