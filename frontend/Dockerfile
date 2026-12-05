# =============================================================================
# dataplatform_ETL — Web (Frontend SPA + Nginx reverse proxy) multi-stage build
# Produces a single immutable nginx:1.30.8-alpine image with built static UI
# and the reverse-proxy config. The config lives in ../nginx, passed as the
# named build context `nginxconf`:
#   docker build --target production --build-context nginxconf=./nginx ./frontend
# (docker compose and scripts/package-release.sh pass it automatically).
# =============================================================================

# ─── Stage 1: build React + Vite SPA on Node 24 LTS (Debian glibc) ──────────
FROM node:24.23.0-slim AS builder

WORKDIR /app

COPY package.json package-lock.json ./
RUN npm ci

COPY . .

ARG VITE_API_URL=/api/v1
ARG VITE_APP_TIMEZONE=Asia/Ho_Chi_Minh
ENV VITE_API_URL=${VITE_API_URL} \
    VITE_APP_TIMEZONE=${VITE_APP_TIMEZONE}

RUN npm run build

# ─── Stage 2: serve static SPA with Nginx ────────────────────────────────────
FROM nginx:1.30.8-alpine AS production

COPY --from=nginxconf nginx.conf /etc/nginx/nginx.conf
COPY --from=builder /app/dist /usr/share/nginx/html

EXPOSE 80
