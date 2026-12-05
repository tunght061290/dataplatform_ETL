#!/usr/bin/env bash
# =============================================================================
# scripts/package-release.sh — Build & export an offline (air-gap) release bundle.
#
# Usage:
#   ./scripts/package-release.sh [VERSION]          # default: 1.0.0
#   INCLUDE_SEATUNNEL=1 ./scripts/package-release.sh 1.0.0
#
# Output:
#   dist/dataplatform_ETL-v<VERSION>-offline.tar.gz (+ .sha256)
#
# The bundle contains:
#   - Compressed Docker images: backend, web (nginx + built SPA), postgres,
#     redis, autoheal, and optionally seatunnel.
#   - Minimal deployment config: docker-compose.yml, .env.example, nginx/,
#     scripts/init-databases.sql, deploy/digest/, seatunnel/, and core docs.
#   - install-offline.sh: loads images on the air-gapped target host.
# =============================================================================
set -euo pipefail

VERSION="${1:-1.0.0}"
INCLUDE_SEATUNNEL="${INCLUDE_SEATUNNEL:-1}"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DIST_DIR="${ROOT_DIR}/dist"
STAGE_NAME="dataplatform_ETL-v${VERSION}"
STAGE_DIR="${DIST_DIR}/${STAGE_NAME}"
ARCHIVE="${DIST_DIR}/${STAGE_NAME}-offline.tar.gz"

BACKEND_IMAGE="dataplatform-etl-backend:${VERSION}"
WEB_IMAGE="dataplatform-etl-web:${VERSION}"
SEATUNNEL_IMAGE="dataplatform-etl-seatunnel:2.3.13"
POSTGRES_IMAGE="postgres:16.16-alpine"
REDIS_IMAGE="redis:8.12.0-alpine"
AUTOHEAL_IMAGE="willfarrell/autoheal:1.2.0"

echo "=== Packaging dataplatform_ETL v${VERSION} (offline bundle) ==="

echo "[1/5] Building production backend & web images..."
docker build --target production -t "${BACKEND_IMAGE}" "${ROOT_DIR}/backend"
docker build --target production --build-context nginxconf="${ROOT_DIR}/nginx" \
  -t "${WEB_IMAGE}" "${ROOT_DIR}/frontend"

if [ "${INCLUDE_SEATUNNEL}" = "1" ]; then
  echo "[1b/5] Building SeaTunnel image..."
  docker build -t "${SEATUNNEL_IMAGE}" "${ROOT_DIR}/seatunnel"
fi

echo "[2/5] Ensuring pinned infrastructure images are present locally..."
for img in "${POSTGRES_IMAGE}" "${REDIS_IMAGE}" "${AUTOHEAL_IMAGE}"; do
  docker image inspect "${img}" >/dev/null 2>&1 || docker pull "${img}"
done

echo "[3/5] Staging deployment files (no secrets, no git history, no lab data)..."
rm -rf "${STAGE_DIR}"
mkdir -p "${STAGE_DIR}/images" "${STAGE_DIR}/scripts" "${STAGE_DIR}/nginx" \
         "${STAGE_DIR}/deploy/digest" "${STAGE_DIR}/docs" "${STAGE_DIR}/seatunnel/config"

cp "${ROOT_DIR}/docker-compose.yml" "${STAGE_DIR}/"
cp "${ROOT_DIR}/.env.example" "${STAGE_DIR}/"
cp "${ROOT_DIR}/README.md" "${STAGE_DIR}/"
cp "${ROOT_DIR}/Makefile" "${STAGE_DIR}/"
cp "${ROOT_DIR}/nginx/nginx.conf" "${STAGE_DIR}/nginx/"
cp "${ROOT_DIR}/scripts/init-databases.sql" "${STAGE_DIR}/scripts/"
cp "${ROOT_DIR}/scripts/generate-jwt-keys.sh" "${STAGE_DIR}/scripts/"
cp "${ROOT_DIR}/deploy/digest/README.md" \
   "${ROOT_DIR}/deploy/digest/etl-digest.service" \
   "${ROOT_DIR}/deploy/digest/etl-digest.timer" \
   "${ROOT_DIR}/deploy/digest/etl_telegram_digest.py" \
   "${STAGE_DIR}/deploy/digest/"
cp "${ROOT_DIR}/docs/DEPLOY.md" \
   "${ROOT_DIR}/docs/CONFIG.md" \
   "${ROOT_DIR}/docs/OPERATIONS.md" \
   "${STAGE_DIR}/docs/"
[ -f "${ROOT_DIR}/docs/HUONG_DAN_SU_DUNG_ETL_HUB.docx" ] && \
  cp "${ROOT_DIR}/docs/HUONG_DAN_SU_DUNG_ETL_HUB.docx" "${STAGE_DIR}/docs/"

if [ "${INCLUDE_SEATUNNEL}" = "1" ]; then
  cp "${ROOT_DIR}/seatunnel/docker-compose.seatunnel.yml" "${STAGE_DIR}/seatunnel/"
  cp "${ROOT_DIR}/seatunnel/config/seatunnel.yaml" \
     "${ROOT_DIR}/seatunnel/config/hazelcast.yaml.example" \
     "${STAGE_DIR}/seatunnel/config/"
fi

# Pin APP_VERSION inside staged .env.example
sed -i "s/^APP_VERSION=.*/APP_VERSION=${VERSION}/" "${STAGE_DIR}/.env.example"

cat > "${STAGE_DIR}/install-offline.sh" << 'INSTALL_EOF'
#!/usr/bin/env bash
# Load all bundled Docker images on an air-gapped Linux host.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"

echo "=== Loading dataplatform_ETL offline images ==="
for tar_gz in "${HERE}"/images/*.tar.gz; do
  echo "  -> Loading $(basename "${tar_gz}")..."
  gzip -dc "${tar_gz}" | docker load
done

echo ""
echo "✅ All images loaded. Next steps:"
echo "  1. cp .env.example .env && chmod 600 .env   # fill all <...> (see docs/CONFIG.md)"
echo "  2. docker compose --env-file .env up -d --no-build"
echo "  3. docker compose --env-file .env ps"
INSTALL_EOF
chmod +x "${STAGE_DIR}/install-offline.sh"

echo "[4/5] Exporting Docker images (this may take a few minutes)..."
docker save "${BACKEND_IMAGE}" | gzip > "${STAGE_DIR}/images/backend-${VERSION}.tar.gz"
docker save "${WEB_IMAGE}"     | gzip > "${STAGE_DIR}/images/web-${VERSION}.tar.gz"
docker save "${POSTGRES_IMAGE}" "${REDIS_IMAGE}" "${AUTOHEAL_IMAGE}" \
  | gzip > "${STAGE_DIR}/images/infra.tar.gz"
if [ "${INCLUDE_SEATUNNEL}" = "1" ]; then
  docker save "${SEATUNNEL_IMAGE}" | gzip > "${STAGE_DIR}/images/seatunnel-2.3.13.tar.gz"
fi

echo "[5/5] Creating archive and SHA-256 checksum..."
(cd "${DIST_DIR}" && tar -czf "$(basename "${ARCHIVE}")" "${STAGE_NAME}")
(cd "${DIST_DIR}" && sha256sum "$(basename "${ARCHIVE}")" > "$(basename "${ARCHIVE}").sha256")
rm -rf "${STAGE_DIR}"

echo ""
echo "✅ Release bundle created:"
ls -lh "${ARCHIVE}" "${ARCHIVE}.sha256"
