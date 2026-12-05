"""JWT RS256 + bcrypt password + AES-256-GCM for connection passwords."""
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import jwt
from jwt.exceptions import PyJWTError as JWTError
from pwdlib import PasswordHash
from pwdlib.exceptions import PwdlibError
from pwdlib.hashers.bcrypt import BcryptHasher

from app.core.config import settings
from app.core.exceptions import ValidationException

# ─── Bcrypt for user passwords ────────────────────────────────────────────
_password_hash = PasswordHash((BcryptHasher(rounds=settings.BCRYPT_ROUNDS),))

# bcrypt only ever reads the first 72 bytes of a password. passlib + bcrypt<5
# truncated silently; bcrypt>=5 raises instead, which turned a long password
# at login into an unhandled 500. Truncating here keeps every hash written by
# the old stack verifiable; new passwords are capped by
# validate_password_strength so nothing is silently ignored going forward.
BCRYPT_MAX_PASSWORD_BYTES = 72


def _bcrypt_input(password: str) -> bytes:
    return password.encode("utf-8")[:BCRYPT_MAX_PASSWORD_BYTES]


def hash_password(password: str) -> str:
    return _password_hash.hash(_bcrypt_input(password))


def verify_password(plain: str, hashed: str) -> bool:
    """False for a wrong password or an unusable stored hash — never raises."""
    try:
        return _password_hash.verify(_bcrypt_input(plain), hashed)
    except (PwdlibError, ValueError, TypeError):
        return False


# ─── Password strength (P1-1 audit 2026-05-19) ───────────────────────────
# NHNN TT09 baseline + NIST 800-63B: ≥8 chars, mix upper/lower/digit/special.
# Áp cho create_user, change_password, admin_set_password.
_SPECIAL_CHARS = r"!@#$%^&*()_+\-=\[\]{};':\"\\|,.<>/?`~"
_PWD_MIN_LEN = 8


def validate_password_strength(password: str) -> None:
    """Raise ValidationException nếu password không đủ mạnh.

    Yêu cầu:
    - ≥ 8 ký tự, ≤ 72 byte UTF-8 (giới hạn của bcrypt)
    - ≥ 1 chữ hoa
    - ≥ 1 chữ thường
    - ≥ 1 chữ số
    - ≥ 1 ký tự đặc biệt
    """
    errors = []
    if len(password) < _PWD_MIN_LEN:
        errors.append(f"≥{_PWD_MIN_LEN} ký tự")
    if len(password.encode("utf-8")) > BCRYPT_MAX_PASSWORD_BYTES:
        errors.append(f"≤{BCRYPT_MAX_PASSWORD_BYTES} byte (chữ có dấu tính 2–3 byte)")
    if not re.search(r"[A-Z]", password):
        errors.append("≥1 chữ hoa (A-Z)")
    if not re.search(r"[a-z]", password):
        errors.append("≥1 chữ thường (a-z)")
    if not re.search(r"\d", password):
        errors.append("≥1 chữ số (0-9)")
    if not re.search(f"[{re.escape(_SPECIAL_CHARS)}]", password):
        errors.append("≥1 ký tự đặc biệt (!@#$...)")
    if errors:
        raise ValidationException(
            "Mật khẩu chưa đủ mạnh — yêu cầu: " + ", ".join(errors)
        )


# ─── JWT RS256 ────────────────────────────────────────────────────────────
def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def create_access_token(data: dict[str, Any]) -> str:
    payload = data.copy()
    payload.update(
        {
            "exp": _now_utc() + timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES),
            "iat": _now_utc(),
            # Sub-second issue time (revocation cutoff) and a nonce, so one
            # session's access token can be revoked without the others.
            "iat_ts": time.time(),
            "jti": uuid.uuid4().hex,
            "type": "access",
        }
    )
    return jwt.encode(payload, settings.jwt_private_key, algorithm=settings.JWT_ALGORITHM)


def create_refresh_token(data: dict[str, Any]) -> str:
    payload = data.copy()
    payload.update(
        {
            "exp": _now_utc() + timedelta(days=settings.JWT_REFRESH_TOKEN_EXPIRE_DAYS),
            "iat": _now_utc(),
            "iat_ts": time.time(),
            "type": "refresh",
            # Distinguish simultaneous sessions for the same user. Without a
            # nonce, two tokens issued in the same JWT timestamp second can be
            # byte-identical and revoking one session revokes the other.
            "jti": uuid.uuid4().hex,
        }
    )
    return jwt.encode(payload, settings.jwt_private_key, algorithm=settings.JWT_ALGORITHM)


def decode_token(token: str) -> dict[str, Any]:
    """Decode JWT — raises JWTError (PyJWTError) if invalid/expired."""
    return jwt.decode(token, settings.jwt_public_key, algorithms=[settings.JWT_ALGORITHM])


def decode_token_unverified_exp(token: str) -> dict[str, Any]:
    """Verify signature but skip ``exp`` validation (used during logout revocation)."""
    return jwt.decode(
        token,
        settings.jwt_public_key,
        algorithms=[settings.JWT_ALGORITHM],
        options={"verify_exp": False},
    )


__all__ = [
    "decode_token_unverified_exp",
    "hash_password",
    "verify_password",
    "validate_password_strength",
    "create_access_token",
    "create_refresh_token",
    "decode_token",
    "encrypt_password",
    "decrypt_password",
    "encrypt_secret_str",
    "decrypt_secret_str",
    "is_encrypted_secret",
    "ENC_PREFIX",
    "JWTError",
]


# ─── AES-256-GCM for connection passwords (M1) ────────────────────────────
def _aes_key_bytes() -> bytes:
    """AES_KEY must decode to 32 bytes (64-char hex or >=32-byte string; no padding).

    A short key used to be zero-padded to 32 bytes, silently accepting a weak
    key for every stored connection password.
    """
    raw = settings.AES_KEY or ""
    if len(raw) == 64:
        try:
            return bytes.fromhex(raw)
        except ValueError:
            pass
    encoded = raw.encode("utf-8")
    if len(encoded) < 32:
        raise ValueError(
            "AES_KEY must be at least 32 bytes (or 64 hex chars); zero-padding is disabled."
        )
    return encoded[:32]


def encrypt_password(plain: str) -> tuple[bytes, bytes]:
    """Returns (ciphertext, iv)."""
    aes = AESGCM(_aes_key_bytes())
    iv = os.urandom(12)
    ct = aes.encrypt(iv, plain.encode(), None)
    return ct, iv


def decrypt_password(ciphertext: bytes, iv: bytes) -> str:
    aes = AESGCM(_aes_key_bytes())
    return aes.decrypt(iv, ciphertext, None).decode()


# ─── String-friendly secret envelope (M10 P0-1 — NHNN TT09 §6.3) ──────────
# Stored shape: f"{ENC_PREFIX}{base64(iv||ciphertext)}". Self-describing so
# we can detect already-encrypted rows on re-encrypt and round-trip through
# JSONB without separate (ciphertext, iv) columns.
ENC_PREFIX = "enc:v1:"


def is_encrypted_secret(value: object) -> bool:
    return isinstance(value, str) and value.startswith(ENC_PREFIX)


def encrypt_secret_str(plain: str) -> str:
    """Encrypt a string secret for at-rest storage (JSONB / Redis JSON).

    Idempotent: re-encrypting an already-enveloped value returns it unchanged.
    Empty / None passes through (caller decides — we never wrap empties).
    """
    import base64
    if plain is None or plain == "":
        return plain  # type: ignore[return-value]
    if is_encrypted_secret(plain):
        return plain
    ct, iv = encrypt_password(plain)
    return ENC_PREFIX + base64.b64encode(iv + ct).decode("ascii")


def decrypt_secret_str(value: object) -> object:
    """Reverse of encrypt_secret_str. Pass-through for non-enveloped values
    (legacy plaintext rows from pre-migration deployments)."""
    import base64
    if not is_encrypted_secret(value):
        return value
    blob = base64.b64decode(value[len(ENC_PREFIX):])  # type: ignore[index]
    iv, ct = blob[:12], blob[12:]
    return decrypt_password(ct, iv)
