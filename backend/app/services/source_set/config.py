"""The configuration stored on ``pipeline_tables.source_set``.

Two shapes cover the handover list (docs/Danh_sach_bang_CCBS_BILLING_19102026.xlsx):

``periodic``  one month per load. The month is in the table name
              (``DANHBA_DDS_{MMYYYY}``, ``TRANGTHAITB_{YYYYMM}``) and is written
              into ``period_column`` of every row; a load replaces exactly its
              months in the target.
``snapshot``  the current state of every member, replacing the whole target.

Members are either every owner ``<schema_prefix><CODE>`` the dictionary
lists (``CCS_HNI`` → ``HNI``), of which ``include`` names the ones the target
takes, or a fixed ``schemas`` list. ``member_column`` receives the code.
"""
from __future__ import annotations

import re
from datetime import date
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# Oracle identifiers as the dictionary stores them (quoted mixed case is not
# used by any source here and would need quoting everywhere).
_IDENT = re.compile(r"^[A-Z][A-Z0-9_$#]{0,127}$")
_LINK = re.compile(r"^[A-Z][A-Z0-9_$#.]{0,127}$")
_CODE = re.compile(r"^[A-Z0-9][A-Z0-9_$#]{0,63}$")
_PERIOD = re.compile(r"^\d{4}(0[1-9]|1[0-2])$")
_WINDOW = re.compile(r"^([01]\d|2[0-3]):[0-5]\d-([01]\d|2[0-3]):[0-5]\d$")
PERIOD_TOKENS = {"{MMYYYY}": "MMYYYY", "{YYYYMM}": "YYYYMM"}
_TOKEN = re.compile(r"\{[A-Z]+\}")
# The target column names a load writes into its own rows: never source columns.
DERIVED_KINDS = ("member", "period")


def format_period(yyyymm: str, fmt: str) -> str:
    """``202610`` as the table name / column spells it."""
    if fmt == "YYYYMM":
        return yyyymm
    if fmt == "MMYYYY":
        return yyyymm[4:] + yyyymm[:4]
    raise ValueError(f"Định dạng kỳ không hỗ trợ: {fmt}")


class SourceSetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    kind: Literal["periodic", "snapshot"]
    schema_prefix: Optional[str] = None
    schemas: list[str] = Field(default_factory=list)
    table: str
    db_link: Optional[str] = None
    member_column: Optional[str] = None
    period_column: Optional[str] = None
    period_format: Optional[Literal["MMYYYY", "YYYYMM"]] = None
    period_offset_months: int = -1
    first_period: Optional[str] = None
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    expected_empty: list[str] = Field(default_factory=list)
    null_columns: list[str] = Field(default_factory=list)
    readers: int = 4
    min_age_minutes: int = 60
    count_check: Optional[bool] = None
    window: str = "18:00-02:00"
    max_periods_per_run: int = 3
    # The serving table a trial target (ZZ_TEST_<table>) stands in for: the
    # external-writer watch fingerprints it, and the trial is compared to it.
    trial_of: Optional[str] = None

    @field_validator("table", "schema_prefix", "member_column", "period_column", "trial_of", "db_link", mode="before")
    @classmethod
    def _upper(cls, value: Any) -> Any:
        return value.strip().upper() if isinstance(value, str) and value.strip() else (None if value == "" else value)

    @field_validator("schemas", "include", "exclude", "expected_empty", "null_columns", mode="before")
    @classmethod
    def _upper_list(cls, value: Any) -> Any:
        if isinstance(value, str):
            value = [v for v in re.split(r"[\s,;]+", value) if v]
        if isinstance(value, list):
            seen: list[str] = []
            for item in value:
                text = str(item).strip().upper()
                if text and text not in seen:
                    seen.append(text)
            return seen
        return value

    @model_validator(mode="after")
    def _check(self) -> "SourceSetConfig":
        tokens = _TOKEN.findall(self.table)
        bare = _TOKEN.sub("", self.table)
        if not _IDENT.match(bare.rstrip("_") or "X") or any(t not in PERIOD_TOKENS for t in tokens):
            raise ValueError(
                "Tên bảng nguồn chỉ gồm chữ hoa, số, _ và tối đa một ký hiệu kỳ {MMYYYY} hoặc {YYYYMM}."
            )
        if len(tokens) > 1:
            raise ValueError("Tên bảng nguồn chỉ được có một ký hiệu kỳ.")
        if self.kind == "periodic":
            if len(tokens) != 1:
                raise ValueError("Bảng theo kỳ phải có ký hiệu kỳ trong tên, ví dụ DANHBA_DDS_{MMYYYY}.")
            if not self.period_column or not self.period_format:
                raise ValueError("Bảng theo kỳ cần cột kỳ ở đích và định dạng kỳ (MMYYYY/YYYYMM).")
        elif tokens:
            raise ValueError("Bảng hiện trạng (snapshot) không có ký hiệu kỳ trong tên.")
        if bool(self.schema_prefix) == bool(self.schemas):
            raise ValueError("Khai đúng một trong hai: tiền tố schema (vd CCS_) hoặc danh sách schema cố định.")
        if self.schema_prefix and not _IDENT.match(self.schema_prefix):
            raise ValueError(f"Tiền tố schema không hợp lệ: {self.schema_prefix}")
        for owner in self.schemas:
            if not _IDENT.match(owner):
                raise ValueError(f"Tên schema không hợp lệ: {owner}")
        if self.schema_prefix and not self.member_column:
            raise ValueError("Gộp nhiều schema cần một cột ghi mã thành viên (vd MA_TINH).")
        if self.schema_prefix and not self.include:
            # A schema that appears later (CCS_KHD) is reported, never taken
            # silently: the list of members is what a person chose.
            raise ValueError("Chọn các thành viên được nạp (danh sách mã sau tiền tố schema).")
        if len(self.schemas) > 1 and not self.member_column:
            raise ValueError("Gộp nhiều schema cần một cột ghi mã thành viên (vd MA_TINH).")
        for name in (self.member_column, self.period_column, self.trial_of):
            if name and not _IDENT.match(name):
                raise ValueError(f"Tên cột/bảng không hợp lệ: {name}")
        if self.member_column and self.member_column == self.period_column:
            raise ValueError("Cột mã thành viên và cột kỳ phải khác nhau.")
        if self.db_link and not _LINK.match(self.db_link):
            raise ValueError(f"Tên db link không hợp lệ: {self.db_link}")
        for code in (*self.include, *self.exclude, *self.expected_empty):
            if not _CODE.match(code):
                raise ValueError(f"Mã thành viên không hợp lệ: {code}")
        for name in self.null_columns:
            if not _IDENT.match(name):
                raise ValueError(f"Tên cột không hợp lệ: {name}")
        if self.first_period and not _PERIOD.match(self.first_period):
            raise ValueError("Kỳ bắt đầu phải dạng YYYYMM, ví dụ 202610.")
        if not 1 <= self.readers <= 16:
            raise ValueError("Số luồng đọc trong khoảng 1–16.")
        if not 0 <= self.min_age_minutes <= 1440:
            raise ValueError("Tuổi tối thiểu của bảng nguồn trong khoảng 0–1440 phút.")
        if not 1 <= self.max_periods_per_run <= 12:
            raise ValueError("Số kỳ mỗi lần chạy trong khoảng 1–12.")
        if not -24 <= self.period_offset_months <= 0:
            raise ValueError("Độ lệch kỳ trong khoảng -24..0 tháng.")
        if not _WINDOW.match(self.window):
            raise ValueError("Khung giờ dạng HH:MM-HH:MM, ví dụ 18:00-02:00.")
        return self

    # ── derived values ──────────────────────────────────────────────────
    @property
    def table_token(self) -> Optional[str]:
        found = _TOKEN.findall(self.table)
        return PERIOD_TOKENS[found[0]] if found else None

    @property
    def counts_rows(self) -> bool:
        """Whether each member is counted before the read and the count must
        equal what the read returned. A closed month gets no inserts after it
        is created, so a different count means it was still being loaded; a
        live snapshot moves on, so it is not counted by default."""
        return self.kind == "periodic" if self.count_check is None else bool(self.count_check)

    def table_for(self, period: Optional[str]) -> str:
        token = self.table_token
        if token is None:
            return self.table
        if period is None:
            raise ValueError("Thiếu kỳ để dựng tên bảng nguồn.")
        return _TOKEN.sub(format_period(period, token), self.table)

    def period_value(self, period: str) -> str:
        return format_period(period, self.period_format or "YYYYMM")

    def member_code(self, owner: str) -> str:
        if self.schema_prefix:
            return owner[len(self.schema_prefix):]
        return owner

    def owner_of(self, code: str) -> str:
        return f"{self.schema_prefix}{code}" if self.schema_prefix else code

    def owner_matches(self, owner: str) -> bool:
        if self.schema_prefix:
            rest = owner[len(self.schema_prefix):] if owner.startswith(self.schema_prefix) else ""
            return bool(rest) and bool(_CODE.match(rest))
        return owner in self.schemas

    @property
    def label(self) -> str:
        """What a person reads as the source: ``CCS_*.DANHBA_DDS_{MMYYYY}@BI_BILLING``."""
        if self.schema_prefix:
            owner = f"{self.schema_prefix}*"
        elif len(self.schemas) == 1:
            owner = self.schemas[0]
        else:
            owner = "{" + ",".join(self.schemas) + "}"
        return f"{owner}.{self.table}" + (f"@{self.db_link}" if self.db_link else "")

    def window_bounds(self) -> tuple[int, int]:
        """Start and end of the batch window in minutes after midnight."""
        start, end = self.window.split("-")
        to_min = lambda t: int(t[:2]) * 60 + int(t[3:])  # noqa: E731
        return to_min(start), to_min(end)

    def inside_window(self, minute_of_day: int) -> bool:
        start, end = self.window_bounds()
        if start <= end:
            return start <= minute_of_day < end
        return minute_of_day >= start or minute_of_day < end


def parse_config(raw: Any) -> SourceSetConfig:
    """The stored JSON as a validated config; ValueError names what is wrong."""
    if isinstance(raw, SourceSetConfig):
        return raw
    if not isinstance(raw, dict):
        raise ValueError("Cấu hình gộp bảng phải là một object JSON.")
    try:
        return SourceSetConfig.model_validate(raw)
    except Exception as exc:  # pydantic ValidationError → one readable line
        errors = getattr(exc, "errors", None)
        if callable(errors):
            parts = []
            for err in errors():
                msg = str(err.get("msg") or "")
                parts.append(msg.removeprefix("Value error, "))
            raise ValueError("; ".join(parts) or str(exc)) from exc
        raise ValueError(str(exc)) from exc


def current_month(today: date) -> str:
    return f"{today.year:04d}{today.month:02d}"


def edit_members(
    raw: dict[str, Any],
    *,
    add: list[str] = (),
    remove: list[str] = (),
    exclude: list[str] = (),
    expected_empty: Optional[list[str]] = None,
) -> dict[str, Any]:
    """The configuration after taking members in or leaving them out.

    ``add`` takes a schema in ("Đưa vào"); ``remove`` stops loading it but
    keeps warning when it shows up; ``exclude`` stops both ("Bỏ qua"). The
    result is validated like any saved configuration.
    """
    out = dict(raw)
    dropped = {c.upper() for c in remove} | {c.upper() for c in exclude}
    taken = {c.upper() for c in add}
    include = [c for c in out.get("include", []) if c.upper() not in dropped]
    include += [c.upper() for c in add if c.upper() not in {i.upper() for i in include}]
    out["include"] = include
    out["expected_empty"] = [
        c for c in (expected_empty if expected_empty is not None else out.get("expected_empty", []))
        if c.upper() not in dropped
    ]
    out["exclude"] = sorted(
        {c for c in out.get("exclude", []) if c.upper() not in taken} | {c.upper() for c in exclude}
    )
    return parse_config(out).model_dump(exclude_none=True)
