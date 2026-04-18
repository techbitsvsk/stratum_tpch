#!/usr/bin/env sh
set -e

MINIO_URL="${MINIO_ENDPOINT:-http://minio:9000}"
MINIO_USER="${MINIO_ROOT_USER:-minioadmin}"
MINIO_PASS="${MINIO_ROOT_PASSWORD:-minioadmin}"
BUCKET="${MINIO_BUCKET:-stratum}"
NESSIE_URL="${NESSIE_URL:-http://nessie:19120}"
ICEBERG_BASE="${NESSIE_URL}/iceberg/v1/main"

# ── 1. Wait for MinIO ─────────────────────────────────────────────────────────
echo "[bootstrap] Waiting for MinIO at ${MINIO_URL}..."
until mc alias set local "${MINIO_URL}" "${MINIO_USER}" "${MINIO_PASS}" 2>/dev/null; do
  sleep 2
done
echo "[bootstrap] MinIO ready."

# ── 2. Create warehouse bucket ────────────────────────────────────────────────
if mc ls "local/${BUCKET}" >/dev/null 2>&1; then
  echo "[bootstrap] Bucket '${BUCKET}' already exists."
else
  mc mb "local/${BUCKET}"
  echo "[bootstrap] Created bucket '${BUCKET}'."
fi

# ── 3. Wait for Nessie Iceberg REST endpoint ──────────────────────────────────
echo "[bootstrap] Waiting for Nessie Iceberg REST at ${NESSIE_URL}..."
until curl -sf "${NESSIE_URL}/iceberg/v1/config" >/dev/null 2>&1; do
  sleep 3
done
echo "[bootstrap] Nessie ready."

# ── 4. Create medallion namespaces ────────────────────────────────────────────
for NS in bronze silver gold; do
  HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
    -X POST "${ICEBERG_BASE}/namespaces" \
    -H "Content-Type: application/json" \
    -d "{\"namespace\": [\"${NS}\"]}")

  case "$HTTP_CODE" in
    200|201) echo "[bootstrap] Created namespace '${NS}'." ;;
    409)     echo "[bootstrap] Namespace '${NS}' already exists — skipping." ;;
    *)       echo "[bootstrap] WARNING: POST namespaces/${NS} returned HTTP ${HTTP_CODE}" ;;
  esac
done

echo "[bootstrap] Done. Buckets and namespaces are ready."
