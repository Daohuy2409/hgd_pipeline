#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"
PACKAGE_PARENT="$(cd -- "$PROJECT_ROOT/.." && pwd)"
ENV_FILE="${C360_ENV_FILE:-$PROJECT_ROOT/.env.c360}"

if [[ ! -r "$ENV_FILE" ]]; then
    echo "[ERROR] Không đọc được runtime env: $ENV_FILE" >&2
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

cd "$PACKAGE_PARENT"
exec python3 -u -m streaming_pipeline.api.run_server
