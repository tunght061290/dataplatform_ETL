"""Oracle driver errors must reach the operator as an actionable message.

Before 2026-11-30 a connection test with a wrong password (ORA-01017) or a
wrong service name (ORA-12514) fell through every category and showed the
generic "Thao tác thất bại do lỗi hệ thống" — the operator could not tell
which field to fix.
"""
import pytest

from app.core.error_messages import humanize_infra_error


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("ORA-01017: invalid username/password; logon denied", "ORA-01017"),
        ("ORA-01017: invalid credential or not authorized; logon denied", "ORA-01017"),
        (
            "ORA-12514: TNS:listener does not currently know of service requested in connect descriptor",
            "ORA-12514",
        ),
        (
            'DPY-6001: cannot connect to database (CONNECTION_ID=abc). Service "foo" is not registered '
            "with the listener at host 10.0.0.1 port 1521. (Similar to ORA-12514)",
            "ORA-12514",
        ),
        ("ORA-12505: TNS:listener does not currently know of SID given in connect descriptor", "ORA-12505"),
        ("ORA-12541: TNS:no listener", "ORA-12541"),
        ("ORA-28000: the account is locked", "ORA-28000"),
        ("ORA-28001: the password has expired", "ORA-28001"),
        ("ORA-01045: user ETL lacks CREATE SESSION privilege; logon denied", "ORA-01045"),
    ],
)
def test_oracle_errors_are_humanized(raw: str, expected: str):
    msg = humanize_infra_error(raw, include_detail=False)
    assert expected in msg
    assert "lỗi hệ thống" not in msg


def test_wrong_service_name_points_at_the_service_name_field():
    msg = humanize_infra_error(
        "ORA-12514: TNS:listener does not currently know of service requested in connect descriptor",
        include_detail=False,
    )
    assert "Service name" in msg


def test_generic_categories_still_win_for_other_drivers():
    assert "Xác thực" in humanize_infra_error('password authentication failed for user "x"')
    assert "timeout" in humanize_infra_error("connection timed out").lower()
