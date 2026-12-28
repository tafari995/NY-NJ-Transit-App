#!/bin/bash
set -e
cd "$(dirname "$0")"

docker compose up --build --detach "$@"
echo "Frontend, backend, and PostgreSQL are running in the background."
