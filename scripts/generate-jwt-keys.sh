#!/bin/bash
# scripts/generate-jwt-keys.sh — chạy trên HOST, tạo RSA 2048 key pair
# Idempotent: nếu key đã tồn tại → skip.
set -e

KEYS_DIR="backend/keys"
mkdir -p "$KEYS_DIR"

if [ -f "$KEYS_DIR/private.pem" ]; then
  echo "⚠️  Keys đã tồn tại tại $KEYS_DIR/. Xóa trước nếu muốn regen."
  exit 0
fi

echo "🔑 Generating RSA 2048 key pair..."
openssl genrsa -out "$KEYS_DIR/private.pem" 2048
openssl rsa -in "$KEYS_DIR/private.pem" -pubout -out "$KEYS_DIR/public.pem"
chmod 600 "$KEYS_DIR/private.pem"
echo "✅ Done. Keys saved to $KEYS_DIR/"
