"""JDBC URL + driver class mapping theo db_type của Connection (M2-C)."""
from app.core.exceptions import ValidationException

# Map db_type → (jdbc_url_template, driver_class)
# Template dùng .format(host=..., port=..., db=...).
_JDBC_TEMPLATES: dict[str, tuple[str, str]] = {
    "postgresql": (
        "jdbc:postgresql://{host}:{port}/{db}",
        "org.postgresql.Driver",
    ),
    "mysql": (
        "jdbc:mysql://{host}:{port}/{db}",
        "com.mysql.cj.jdbc.Driver",
    ),
    "sqlserver": (
        "jdbc:sqlserver://{host}:{port};databaseName={db}",
        "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    ),
    # SingleStore wire-compat MySQL → tận dụng mysql-connector-j có sẵn trong
    # SeaTunnel image. URL prefix `jdbc:mysql` hoạt động với SingleStore.
    "singlestore": (
        "jdbc:mysql://{host}:{port}/{db}",
        "com.mysql.cj.jdbc.Driver",
    ),
    "oracle": (
        "jdbc:oracle:thin:@{host}:{port}/{db}",
        "oracle.jdbc.OracleDriver",
    ),
}


def jdbc_url(db_type: str, host: str, port: int, database: str) -> str:
    if db_type not in _JDBC_TEMPLATES:
        raise ValidationException(
            f"db_type='{db_type}' chưa hỗ trợ codegen JDBC "
            f"(supported: {sorted(_JDBC_TEMPLATES)})"
        )
    tmpl, _ = _JDBC_TEMPLATES[db_type]
    return tmpl.format(host=host, port=port, db=database)


def jdbc_driver(db_type: str) -> str:
    if db_type not in _JDBC_TEMPLATES:
        raise ValidationException(
            f"db_type='{db_type}' chưa hỗ trợ codegen JDBC"
        )
    _, drv = _JDBC_TEMPLATES[db_type]
    return drv


def jdbc_source_properties(
    db_type: str,
    *,
    read_timeout_ms: int,
    connect_timeout_ms: int,
) -> dict[str, str]:
    """Tên property timeout MỖI driver khác nhau — gửi sai tên = bị bỏ qua
    âm thầm. Trước fix này template hardcode `socketTimeout` (Postgres) cho
    MỌI source kể cả Oracle → Oracle JDBC ignore → không có read timeout →
    bảng to + nguồn chậm = treo cho đến khi TCP/Oracle server kill session
    (sự cố DWB_ACCT_ACTVTN_BH ngày 2026-06-25).

    Refs:
      - Oracle: oracle.net.READ_TIMEOUT / CONNECT_TIMEOUT (ms)
      - PostgreSQL: socketTimeout (giây), connectTimeout (giây)
      - MySQL/SingleStore: socketTimeout (ms), connectTimeout (ms)
      - SQL Server: socketTimeout (ms), loginTimeout (giây)
    """
    if db_type == "oracle":
        return {
            "oracle.net.READ_TIMEOUT": str(read_timeout_ms),
            "oracle.net.CONNECT_TIMEOUT": str(connect_timeout_ms),
            "oracle.jdbc.ReadTimeout": str(read_timeout_ms),
        }
    if db_type == "postgresql":
        return {
            "socketTimeout": str(read_timeout_ms // 1000),
            "connectTimeout": str(connect_timeout_ms // 1000),
            "tcpKeepAlive": "true",
        }
    if db_type in ("mysql", "singlestore"):
        return {
            "socketTimeout": str(read_timeout_ms),
            "connectTimeout": str(connect_timeout_ms),
            "tcpKeepAlive": "true",
        }
    if db_type == "sqlserver":
        return {
            "socketTimeout": str(read_timeout_ms),
            "loginTimeout": str(connect_timeout_ms // 1000),
        }
    return {
        "socketTimeout": str(read_timeout_ms),
        "tcpKeepAlive": "true",
    }
