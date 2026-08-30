#!/usr/bin/env bash
# Generates a MinIO single-key KMS secret for optional SSE-S3 encryption at
# rest. See README.md in this directory for how to wire it in.
set -euo pipefail

KEY_NAME="secureflow-sse"
KEY_B64=$(python3 -c "import secrets, base64; print(base64.b64encode(secrets.token_bytes(32)).decode())")

echo "MINIO_KMS_SECRET_KEY=${KEY_NAME}:${KEY_B64}"
echo ""
echo "Add the line above to .env, then uncomment MINIO_KMS_SECRET_KEY in the"
echo "'minio' service of docker-compose.yml and re-run 'make up'."
