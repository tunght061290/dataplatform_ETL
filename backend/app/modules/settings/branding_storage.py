"""Branding asset storage — Đợt 2 (#5b — 2026-05-18).

Upload logo + favicon vào MinIO bucket `platform-assets` (public-read).
Trả URL public để FE paste vào `branding.logo_url` / `branding.favicon_url`.

Tại sao bucket riêng:
- Tách asset white-label (cache-friendly, public-read) khỏi data buckets
  (`lakehouse-*`) vốn cần private + lifecycle policy nghiêm.
- Lifecycle đơn giản: không cần expire; admin có thể overwrite/del manually.

Tại sao public-read:
- Branding load TRƯỚC login (LoginPage đọc `/public/branding`) → presigned
  URL rotate phức tạp + cache busting awkward. Logo không phải secret nên
  public bucket đơn giản hơn nhiều.
"""
from __future__ import annotations

import io
import secrets
from typing import Final

import boto3
import structlog
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError

from app.core.config import settings

logger = structlog.get_logger()

BUCKET_NAME: Final = "platform-assets"

# Whitelist content types theo extension. SVG vẫn an toàn vì MinIO không
# render — chỉ serve as Content-Type. Browser hiển thị OK.
_LOGO_TYPES: Final = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/svg+xml": ".svg",
    "image/webp": ".webp",
}
_FAVICON_TYPES: Final = {
    "image/x-icon": ".ico",
    "image/vnd.microsoft.icon": ".ico",
    "image/png": ".png",
    "image/svg+xml": ".svg",
}

MAX_LOGO_BYTES: Final = 1 * 1024 * 1024  # 1MB
MAX_FAVICON_BYTES: Final = 256 * 1024  # 256KB


class BrandingUploadError(Exception):
    """Validation / storage error — caller dịch ra 4xx."""


def _s3_client():
    """Boto3 S3 client trỏ MinIO. Tạo mới mỗi call — botocore client an toàn
    thread, không cần pool ở scale này (admin chỉ upload thỉnh thoảng)."""
    return boto3.client(
        "s3",
        endpoint_url=settings.S3_ENDPOINT,
        aws_access_key_id=settings.S3_ACCESS_KEY,
        aws_secret_access_key=settings.S3_SECRET_KEY,
        config=BotoConfig(signature_version="s3v4"),
        region_name="us-east-1",
    )


def _ensure_bucket() -> None:
    """Idempotent: tạo bucket nếu chưa có + set public-read policy."""
    s3 = _s3_client()
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket", "NotFound"):
            s3.create_bucket(Bucket=BUCKET_NAME)
            logger.info("branding_bucket_created", bucket=BUCKET_NAME)
        else:
            raise

    # Public-read policy. Idempotent — PutBucketPolicy ghi đè.
    policy = (
        '{"Version":"2012-10-17","Statement":[{'
        '"Effect":"Allow","Principal":{"AWS":["*"]},'
        '"Action":["s3:GetObject"],'
        f'"Resource":["arn:aws:s3:::{BUCKET_NAME}/*"]'
        '}]}'
    )
    try:
        s3.put_bucket_policy(Bucket=BUCKET_NAME, Policy=policy)
    except ClientError as e:
        # Một số MinIO config không cho set policy qua boto — log và bỏ qua.
        # User vẫn có thể set thủ công qua MinIO console.
        logger.warning(
            "branding_bucket_policy_failed",
            error=str(e),
            hint="Set public-read policy manually via MinIO Console",
        )


def _public_url(key: str) -> str:
    """Build URL public truy cập qua nginx reverse proxy.

    Trả về URL TƯƠNG ĐỐI `/minio/<bucket>/<key>`. Nginx có location `/minio/`
    rewrite + proxy_pass vào `minio:9000` (xem `nginx/nginx.dev.conf`). FE
    nhận URL relative → browser request về cùng origin → tránh CORS, không
    hardcode hostname (dùng được cả dev, staging, prod).

    Tại sao KHÔNG dùng S3_ENDPOINT trực tiếp:
    - `S3_ENDPOINT=http://minio:9000` chỉ resolve được trong docker network.
    - Hardcode `localhost:9000` chỉ hoạt động dev — fail trên prod.
    - Presigned URL phức tạp + asset không phải secret.
    """
    return f"/minio/{BUCKET_NAME}/{key}"


def upload_logo(file_bytes: bytes, content_type: str) -> str:
    """Validate + upload logo. Trả về URL public."""
    return _upload_asset(
        file_bytes,
        content_type,
        allowed=_LOGO_TYPES,
        max_bytes=MAX_LOGO_BYTES,
        prefix="logo",
    )


def upload_favicon(file_bytes: bytes, content_type: str) -> str:
    """Validate + upload favicon. Trả về URL public."""
    return _upload_asset(
        file_bytes,
        content_type,
        allowed=_FAVICON_TYPES,
        max_bytes=MAX_FAVICON_BYTES,
        prefix="favicon",
    )


def _upload_asset(
    file_bytes: bytes,
    content_type: str,
    *,
    allowed: dict[str, str],
    max_bytes: int,
    prefix: str,
) -> str:
    # Normalize content_type (đôi khi browser gửi 'image/jpg' vs 'image/jpeg').
    ct = (content_type or "").lower().split(";", 1)[0].strip()
    if ct not in allowed:
        raise BrandingUploadError(
            f"Định dạng không hỗ trợ: {ct or '<empty>'}. "
            f"Cho phép: {', '.join(sorted(allowed.keys()))}"
        )
    if len(file_bytes) > max_bytes:
        raise BrandingUploadError(
            f"File quá lớn: {len(file_bytes)} bytes. Tối đa {max_bytes} bytes."
        )
    if len(file_bytes) == 0:
        raise BrandingUploadError("File rỗng")

    _ensure_bucket()

    # Random suffix → cache-bust khi admin upload thay logo. Key cũ vẫn tồn
    # tại trong bucket (admin có thể xoá thủ công nếu cần).
    suffix = secrets.token_hex(6)
    ext = allowed[ct]
    key = f"{prefix}-{suffix}{ext}"

    s3 = _s3_client()
    s3.upload_fileobj(
        io.BytesIO(file_bytes),
        BUCKET_NAME,
        key,
        ExtraArgs={
            "ContentType": ct,
            # Cache aggressively — random key đảm bảo unique URL mỗi upload.
            "CacheControl": "public, max-age=31536000, immutable",
        },
    )

    url = _public_url(key)
    logger.info(
        "branding_asset_uploaded",
        prefix=prefix,
        key=key,
        size=len(file_bytes),
        url=url,
    )
    return url
