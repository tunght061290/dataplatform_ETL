"""bcrypt>=5 rejects passwords over 72 bytes instead of truncating them.

05/12/2026: after the passlib → pwdlib move, a login with an 80-byte password
raised pwdlib.HashVerificationError (not a ValueError) and the API answered
500 to an unauthenticated caller; users whose password was longer than 72
bytes under passlib (which truncated) could no longer log in.
"""
import bcrypt
import pytest
from httpx import AsyncClient

from app.core.exceptions import ValidationException
from app.core.security import hash_password, validate_password_strength, verify_password
from app.models.user import User

LONG = "Aa1#" + "x" * 80  # 84 bytes


def test_long_password_verifies_false_instead_of_raising():
    assert verify_password(LONG, hash_password("Admin@123456")) is False


def test_hash_written_by_passlib_for_a_long_password_still_verifies():
    # passlib + bcrypt 4 hashed only the first 72 bytes.
    legacy = bcrypt.hashpw(LONG.encode()[:72], bcrypt.gensalt(4)).decode()
    assert verify_password(LONG, legacy) is True
    assert verify_password(LONG[:-1] + "y", legacy) is True  # byte 84 never counted
    assert verify_password("Aa1#short", legacy) is False


def test_garbage_stored_hash_is_a_failed_login():
    assert verify_password("Admin@123456", "not-a-hash") is False
    assert verify_password("Admin@123456", "") is False


def test_new_password_over_72_bytes_is_rejected_with_a_reason():
    with pytest.raises(ValidationException, match="72 byte"):
        validate_password_strength(LONG)
    # 8 Vietnamese letters x 3 bytes + markers stays under the cap.
    validate_password_strength("Mậtkhẩu#2026")


@pytest.mark.asyncio
async def test_login_with_long_password_is_401_not_500(client: AsyncClient, admin_user: User):
    for username in (admin_user.username, "nobody_here"):
        res = await client.post(
            "/api/v1/auth/login", json={"username": username, "password": LONG}
        )
        assert res.status_code == 401, res.text
