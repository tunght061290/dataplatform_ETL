"""Stable, SQL-free failure summaries shared by batch UI, events and retries."""
from __future__ import annotations

import re
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class BatchFailure:
    code: str
    summary: str
    action: str
    retryable: bool
    phase: str = "load"

    def message(self) -> str:
        return f"{self.summary} [{self.code}]" + (f"\n{self.action}" if self.action else "")

    def as_dict(self) -> dict:
        return asdict(self)


_ORACLE = {
    "00028": ("Phiên kết nối Oracle bị ngắt.", "Kiểm tra nguyên nhân ngắt session phía Oracle; hệ thống chỉ thử lại theo chính sách retry của pipeline.", True),
    "03113": ("Kết nối Oracle bị mất khi đang xử lý.", "Kiểm tra trạng thái Oracle và đường truyền.", True),
    "03114": ("Phiên Oracle không còn kết nối.", "Kiểm tra trạng thái Oracle và đường truyền.", True),
    "03135": ("Kết nối Oracle bị mất trong lúc truyền dữ liệu.", "Kiểm tra timeout, tải nguồn và đường truyền.", True),
    "01013": ("Truy vấn Oracle bị hủy.", "Kiểm tra thời hạn truy vấn và yêu cầu hủy trong chi tiết lần chạy.", False),
    "00942": ("Không truy cập được bảng hoặc view Oracle.", "Kiểm tra tên schema/bảng và quyền SELECT của kết nối nguồn.", False),
    "00904": ("Truy vấn tham chiếu cột Oracle không hợp lệ.", "Kiểm tra thay đổi cấu trúc nguồn, cột mốc và điều kiện bổ sung.", False),
    "00936": ("Truy vấn Oracle thiếu biểu thức.", "Kiểm tra điều kiện bổ sung và cấu hình cột mốc.", False),
    "01017": ("Oracle từ chối thông tin đăng nhập.", "Cập nhật thông tin kết nối và kiểm tra kết nối lại.", False),
    "12170": ("Kết nối Oracle hết thời gian chờ.", "Kiểm tra mạng, listener và tải nguồn trước khi thử lại.", True),
    "12541": ("Không kết nối được Oracle listener.", "Kiểm tra địa chỉ, cổng và trạng thái listener.", True),
}


# A reader that cannot even open its connection. On the lake's two-node Zeta
# cluster this is a network path missing from one node (25/09: node .94 has no
# route to CSDH/BSS/BI), so the same table may succeed on the next attempt.
_CONNECT_FAILURE = re.compile(
    r"Network Adapter could not establish the connection"
    r"|socket connect lapse"
    r"|Communications link failure"
    r"|Connection refused"
    r"|connect timed out",
    re.I,
)
_CONNECT_TARGET = re.compile(r"socket connect lapse \d+ ms\.\s+([\d.]+)\s+(\d+)", re.I)


def _source_unreachable(diagnostic: str, phase: str) -> BatchFailure | None:
    if not _CONNECT_FAILURE.search(diagnostic):
        return None
    match = _CONNECT_TARGET.search(diagnostic)
    where = f" {match.group(1)}:{match.group(2)}" if match else ""
    return BatchFailure(
        "SOURCE_UNREACHABLE",
        f"Node SeaTunnel không mở được kết nối tới nguồn{where}.",
        "Thường do firewall chưa mở từ một node SeaTunnel (.96/.94) tới nguồn. "
        "Kiểm tra đường mạng từ mọi node rồi chạy lại các bảng lỗi.",
        True,
        phase,
    )


def describe_batch_failure(raw: str | None, *, phase: str = "load") -> BatchFailure:
    text = str(raw or "").strip()
    # JDBC's deepest cause is often a SQL annotation, not the Oracle cause.
    # Never scan SQL literals for codes: a source query may contain 'ORA-...'.
    lines = [re.split(r"\b(?:OriginalSql|Sql)\s*=", line, maxsplit=1, flags=re.I)[0]
             for line in text.splitlines()]
    diagnostic = "\n".join(lines)
    codes = re.findall(r"\bORA-(\d{5})\b", diagnostic, re.I)
    if not codes:
        codes = [n.zfill(5) for n in re.findall(r"\bError\s*:\s*(\d+)\s*,\s*Position\s*:", diagnostic, re.I)]
    for code in reversed(codes):
        if code in _ORACLE:
            summary, action, retryable = _ORACLE[code]
            return BatchFailure(f"ORA-{code}", summary, action, retryable, phase)
    unreachable = _source_unreachable(diagnostic, phase)
    if unreachable is not None:
        return unreachable
    if "BATCH_FENCE_UNCONFIRMED" in text:
        return BatchFailure("BATCH_FENCE_UNCONFIRMED", "Chưa xác nhận job cũ đã dừng.",
                            "Dữ liệu đích chưa được dọn cho lần chạy mới. Kiểm tra trạng thái job trên SeaTunnel.", True, "prepare")
    if "BATCH_SUBMIT_UNCONFIRMED" in text:
        return BatchFailure("BATCH_SUBMIT_UNCONFIRMED", "Chưa nhận được xác nhận gửi job từ SeaTunnel.",
                            "Job có thể đã được tạo. Phải kiểm tra job hiện có trước khi gửi lại.", True, "prepare")
    # A lake column SeaTunnel created as boolean from NUMBER(1) while the
    # source now reads as another number (CSDH TBL_HT003_DETAIL, 03/11).
    if re.search(r"Cannot convert to boolean", diagnostic, re.I):
        return BatchFailure(
            "LAKE_BOOLEAN_COLUMN",
            "Cột số của nguồn đang lưu kiểu boolean ở bảng lake nên không ghi được.",
            "Lần chuẩn bị chưa tự đổi được cột (bảng quá 5 triệu dòng hoặc đổi lỗi — xem log). "
            "Chuyển cột ngoài giờ job: python -m app.scripts.migrate_lake_standard_table "
            "--pipeline <pipeline> --table <bảng> --booleans --apply, rồi chạy lại bảng.",
            False,
            phase,
        )
    candidates = re.findall(r"Caused by:\s*([^\n]+)", diagnostic)
    candidates = [c for c in candidates if not re.match(r"Error\s*:\s*\d+", c)]
    root = (candidates[-1] if candidates else diagnostic).strip()
    root = re.sub(r"^[\w.$]+(?:Exception|Error):\s*", "", root)
    root = re.split(r"\b(?:SELECT|INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM)\b", root, maxsplit=1, flags=re.I)[0]
    root = re.sub(r"\s+", " ", root).strip(" ,:;")
    # The stored error is itself a previous message() — mark_terminal and the
    # alert both describe it again. Drop the tags an earlier pass appended or
    # every pass adds one more: alerts reached "[ORA-01555]" four times.
    root = re.sub(r"(?:\s*\[(?:ORA-\d{5}|BATCH_[A-Z_]+)\])+$", "", root)
    root = root[:400] or "Lần chạy thất bại; xem chẩn đoán trong chi tiết lần chạy."
    return BatchFailure(f"ORA-{codes[-1]}" if codes else "BATCH_EXECUTION_FAILED", root, "", False, phase)


def batch_error_message(raw: str | None) -> str | None:
    return describe_batch_failure(raw).message() if raw else raw
