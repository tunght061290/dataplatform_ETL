"""The configuration stored on ``pipeline_tables.source_set``.

A source set is one target fed by many source tables of the same shape:

``periodic``  one period per load. The period is in the table name
              (``orders_{YYYYMM}``, ``DANHBA_{MMYYYY}``, ``log_{YYYYMMDD}``,
              ``archive_{YYYY}``) and is written into ``period_column`` of
              every row; a load replaces exactly its periods in the target.
``snapshot``  the current state of every member, replacing the whole target.

Members are the tables a name pattern matches: ``{member}`` in the schema
(``CCS_{member}`` → schemas CCS_HNI, CCS_HCM … with codes HNI, HCM) or in the
table name (``sales_{member}``), or a fixed list of schemas (each one a
member, its name the code). ``include`` names the members the target takes —
a member that appears later is reported, never taken silently — and
``member_column`` receives the code.

Names keep the case they are written in; the source's dictionary is matched
without regard to case (Oracle stores unquoted names in upper case).

Until 2026-12-03 members were a ``schema_prefix`` and periods months only;
`legacy_keys` reads those configurations (migration 125 rewrote the stored
ones).
"""
from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MEMBER_TOKEN = "{member}"
# Period tokens, the unit they name and how the canonical key is spelled.
PERIOD_FORMATS = {"YYYY": "year", "YYYYMM": "month", "MMYYYY": "month", "YYYYMMDD": "day"}
KEY_LENGTH = {"year": 4, "month": 6, "day": 8}
_TOKEN = re.compile(r"\{([A-Za-z]+)\}")
# What a schema/table name may hold around its tokens. Quoted names with
# spaces or dashes would need quoting rules per database; none is supported.
_NAME = re.compile(r"^[A-Za-z0-9_$#]+$")
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$#]{0,127}$")
_LINK = re.compile(r"^[A-Za-z][A-Za-z0-9_$#.]{0,127}$")
_CODE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_$#]{0,63}$")
_MEMBER_RE = r"(?P<member>[A-Za-z0-9][A-Za-z0-9_$#]{0,63})"
_WINDOW = re.compile(r"^([01]\d|2[0-3]):[0-5]\d-([01]\d|2[0-3]):[0-5]\d$")
# How far back the current period may sit, per unit.
_OFFSET_LIMIT = {"year": 10, "month": 24, "day": 90}
# The target column names a load writes into its own rows: never source columns.
DERIVED_KINDS = ("member", "period")


def format_period(key: str, fmt: str) -> str:
    """A canonical period key (``2026``, ``202610``, ``20261003``) as the
    table name / period column spells it."""
    if fmt == "YYYY":
        return key[:4]
    if fmt == "YYYYMM":
        return key[:6]
    if fmt == "MMYYYY":
        return key[4:6] + key[:4]
    if fmt == "YYYYMMDD":
        return key[:8]
    raise ValueError(f"Định dạng kỳ không hỗ trợ: {fmt}")


def valid_period(key: str, unit: str) -> bool:
    """Whether ``key`` is a real year / month / day in its canonical form."""
    if len(key) != KEY_LENGTH[unit] or not key.isdigit():
        return False
    padded = {"year": key + "0101", "month": key + "01", "day": key}[unit]
    try:
        datetime.strptime(padded, "%Y%m%d")
    except ValueError:
        return False
    return True


def legacy_keys(raw: dict[str, Any]) -> dict[str, Any]:
    """A configuration saved before 2026-12-03, in today's keys.

    ``schema_prefix: CCS_`` is the pattern ``CCS_{member}``; the offset was
    in months; ``expected_empty`` and ``trial_of`` served one customer's
    cut-over and are dropped.
    """
    out = dict(raw)
    if "period_offset_months" in out and "snapshot_every" not in out:
        # Every saved configuration carried the month offset; a snapshot
        # was then taken once a calendar month.
        out["snapshot_every"] = "month"
    prefix = out.pop("schema_prefix", None)
    if prefix and not out.get("schema"):
        out["schema"] = f"{str(prefix).strip()}{MEMBER_TOKEN}"
    if "period_offset_months" in out:
        months = out.pop("period_offset_months")
        out.setdefault("period_offset", months)
    out.pop("expected_empty", None)
    out.pop("trial_of", None)
    return out


def _split(value: Any) -> Any:
    if isinstance(value, str):
        value = [v for v in re.split(r"[\s,;]+", value) if v]
    if isinstance(value, list):
        seen: list[str] = []
        for item in value:
            text = str(item).strip()
            if text and text.casefold() not in {s.casefold() for s in seen}:
                seen.append(text)
        return seen
    return value


class SourceSetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    kind: Literal["periodic", "snapshot"]
    # One schema, or a pattern with {member}; or a fixed list of schemas.
    schema_: Optional[str] = Field(default=None, alias="schema")
    schemas: list[str] = Field(default_factory=list)
    table: str
    db_link: Optional[str] = None  # Oracle only
    member_column: Optional[str] = None
    period_column: Optional[str] = None
    # How the period column is written; the table name's token by default.
    period_format: Optional[Literal["YYYY", "YYYYMM", "MMYYYY", "YYYYMMDD"]] = None
    period_offset: int = -1
    first_period: Optional[str] = None
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    null_columns: list[str] = Field(default_factory=list)
    readers: int = 4
    min_age_minutes: int = 60
    count_check: Optional[bool] = None
    # Automatic runs only inside this window (HH:MM-HH:MM); None = any time.
    window: Optional[str] = None
    max_periods_per_run: int = 3
    # A snapshot is taken on every run, or once a day / once a month.
    snapshot_every: Literal["run", "day", "month"] = "run"

    @model_validator(mode="before")
    @classmethod
    def _legacy(cls, value: Any) -> Any:
        return legacy_keys(value) if isinstance(value, dict) else value

    @field_validator("table", "schema_", "member_column", "period_column", "db_link", "first_period",
                     "window", mode="before")
    @classmethod
    def _strip(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip() or None
        return value

    @field_validator("db_link", mode="after")
    @classmethod
    def _link_upper(cls, value: Optional[str]) -> Optional[str]:
        # An Oracle database link name is not case sensitive.
        return value.upper() if value else value

    @field_validator("schemas", "include", "exclude", "null_columns", mode="before")
    @classmethod
    def _list(cls, value: Any) -> Any:
        return _split(value)

    @model_validator(mode="after")
    def _check(self) -> "SourceSetConfig":
        schema_tokens = _TOKEN.findall(self.schema_ or "")
        table_tokens = _TOKEN.findall(self.table)
        period_tokens = [t for t in table_tokens if t in PERIOD_FORMATS]
        if any(t != "member" for t in schema_tokens):
            raise ValueError("Tên schema chỉ dùng được ký hiệu {member}.")
        if any(t != "member" and t not in PERIOD_FORMATS for t in table_tokens):
            raise ValueError(
                "Tên bảng chỉ dùng {member} và một ký hiệu kỳ {YYYY}, {YYYYMM}, {MMYYYY} hoặc {YYYYMMDD}."
            )
        for label, text in (("schema", self.schema_ or "x"), ("bảng", self.table)):
            bare = _TOKEN.sub("", text)
            if bare and not _NAME.match(bare):
                raise ValueError(f"Tên {label} nguồn chỉ gồm chữ, số, _, $, # và các ký hiệu trong ngoặc nhọn.")
        if len(period_tokens) > 1:
            raise ValueError("Tên bảng nguồn chỉ được có một ký hiệu kỳ.")
        members = schema_tokens.count("member") + table_tokens.count("member")
        if members > 1:
            raise ValueError("Chỉ đặt {member} ở một chỗ: trong tên schema hoặc trong tên bảng.")
        if self.kind == "periodic":
            if len(period_tokens) != 1:
                raise ValueError("Bảng theo kỳ phải có ký hiệu kỳ trong tên, ví dụ orders_{YYYYMM}.")
            if not self.period_column:
                raise ValueError("Bảng theo kỳ cần cột kỳ ở đích (ghi kỳ của mỗi dòng).")
        elif period_tokens:
            raise ValueError("Bảng hiện trạng (thay cả bảng) không có ký hiệu kỳ trong tên.")
        if bool(self.schema_) == bool(self.schemas):
            raise ValueError("Khai đúng một trong hai: schema (có thể kèm {member}) hoặc danh sách schema cố định.")
        for owner in self.schemas:
            if not _NAME.match(owner):
                raise ValueError(f"Tên schema không hợp lệ: {owner}")
        if self.schemas and members:
            raise ValueError("Danh sách schema cố định đã là các thành viên: bỏ {member} khỏi tên bảng.")
        if members and not self.member_column:
            raise ValueError("Gộp nhiều thành viên cần một cột ghi mã thành viên ở đích.")
        if members and not self.include:
            # A member that appears later is reported, never taken silently:
            # the list of members is what a person chose.
            raise ValueError("Chọn các thành viên được nạp.")
        if len(self.schemas) > 1 and not self.member_column:
            raise ValueError("Gộp nhiều schema cần một cột ghi mã thành viên ở đích.")
        for name in (self.member_column, self.period_column):
            if name and not _IDENT.match(name):
                raise ValueError(f"Tên cột không hợp lệ: {name}")
        if (self.member_column and self.period_column
                and self.member_column.casefold() == self.period_column.casefold()):
            raise ValueError("Cột mã thành viên và cột kỳ phải khác nhau.")
        if self.db_link and not _LINK.match(self.db_link):
            raise ValueError(f"Tên db link không hợp lệ: {self.db_link}")
        for code in (*self.include, *self.exclude):
            if not _CODE.match(code):
                raise ValueError(f"Mã thành viên không hợp lệ: {code}")
        for name in self.null_columns:
            if not _IDENT.match(name):
                raise ValueError(f"Tên cột không hợp lệ: {name}")
        unit = self.unit
        if unit:
            if self.period_format and PERIOD_FORMATS[self.period_format] != unit:
                raise ValueError(f"Cột kỳ ghi theo {self.period_format} không khớp kỳ {self.period_token} trong tên bảng.")
            if self.first_period and not valid_period(self.first_period, unit):
                example = {"year": "2026", "month": "202610", "day": "20261003"}[unit]
                raise ValueError(f"Kỳ bắt đầu viết dạng {'YYYYMMDD'[:KEY_LENGTH[unit]]}, ví dụ {example}.")
            limit = _OFFSET_LIMIT[unit]
            if not -limit <= self.period_offset <= 0:
                raise ValueError(f"Độ lệch kỳ trong khoảng -{limit}..0.")
        if not 1 <= self.readers <= 16:
            raise ValueError("Số luồng đọc trong khoảng 1–16.")
        if not 0 <= self.min_age_minutes <= 1440:
            raise ValueError("Tuổi tối thiểu của bảng nguồn trong khoảng 0–1440 phút.")
        if not 1 <= self.max_periods_per_run <= 31:
            raise ValueError("Số kỳ mỗi lần chạy trong khoảng 1–31.")
        if self.window and not _WINDOW.match(self.window):
            raise ValueError("Khung giờ dạng HH:MM-HH:MM, ví dụ 18:00-02:00.")
        return self

    def model_dump(self, **kwargs: Any) -> dict[str, Any]:  # stored with the key `schema`
        kwargs.setdefault("by_alias", True)
        return super().model_dump(**kwargs)

    # ── derived values ──────────────────────────────────────────────────
    @property
    def period_token(self) -> Optional[str]:
        found = [t for t in _TOKEN.findall(self.table) if t in PERIOD_FORMATS]
        return found[0] if found else None

    @property
    def unit(self) -> Optional[str]:
        """``year``, ``month`` or ``day`` for a periodic set."""
        token = self.period_token
        return PERIOD_FORMATS[token] if token else None

    @property
    def member_in(self) -> Optional[str]:
        """Where the member code comes from: ``schema`` / ``table`` (the
        {member} token), ``list`` (fixed schemas) or None (one table)."""
        if MEMBER_TOKEN in (self.schema_ or ""):
            return "schema"
        if MEMBER_TOKEN in self.table:
            return "table"
        if len(self.schemas) > 1:
            return "list"
        return None

    @property
    def counts_rows(self) -> bool:
        """Whether each member is counted before the read and the count must
        equal what the read returned. A closed period gets no inserts after
        it is created, so a different count means it was still being loaded;
        a live snapshot moves on, so it is not counted by default."""
        return self.kind == "periodic" if self.count_check is None else bool(self.count_check)

    def table_for(self, period: Optional[str], code: Optional[str] = None) -> str:
        """The table name of a period (and member, when {member} is in it)."""
        name = self.table
        token = self.period_token
        if token is not None:
            if period is None:
                raise ValueError("Thiếu kỳ để dựng tên bảng nguồn.")
            name = name.replace("{" + token + "}", format_period(period, token))
        if code is not None:
            name = name.replace(MEMBER_TOKEN, code)
        return name

    def schema_for(self, code: Optional[str]) -> str:
        if self.schemas:
            if self.member_in == "list" and code is not None:
                return next((s for s in self.schemas if s.casefold() == code.casefold()), code)
            return self.schemas[0]
        schema = self.schema_ or ""
        return schema.replace(MEMBER_TOKEN, code) if code is not None else schema

    def source_name(self, code: Optional[str], period: Optional[str]) -> str:
        return f"{self.schema_for(code)}.{self.table_for(period, code)}"

    def period_value(self, period: str) -> str:
        return format_period(period, self.period_format or self.period_token or "YYYYMM")

    def name_regex(self, part: str, period: Optional[str]) -> re.Pattern:
        """An anchored, case-insensitive match of a schema/table name, with
        the member code in the group ``member``."""
        text = (self.schema_ or "") if part == "schema" else self.table_for(period)
        pieces = text.split(MEMBER_TOKEN)
        body = _MEMBER_RE.join(re.escape(p) for p in pieces)
        return re.compile(f"^{body}$", re.IGNORECASE)

    def like_pattern(self, part: str, period: Optional[str], escape: str = "\\") -> str:
        """The SQL LIKE pattern of a schema/table name ({member} → ``%``)."""
        text = (self.schema_ or "") if part == "schema" else self.table_for(period)

        def esc(chunk: str) -> str:
            return chunk.replace(escape, escape * 2).replace("%", escape + "%").replace("_", escape + "_")

        return "%".join(esc(p) for p in text.split(MEMBER_TOKEN))

    def member_code(self, owner: str, table: str, period: Optional[str] = None) -> Optional[str]:
        """The member a dictionary object is, or None when it does not match."""
        where = self.member_in
        if where == "schema":
            m = self.name_regex("schema", None).match(owner)
            if not m or table.casefold() != self.table_for(period).casefold():
                return None
            return m.group("member")
        if where == "table":
            m = self.name_regex("table", period).match(table)
            if not m or owner.casefold() != self.schema_for(None).casefold():
                return None
            return m.group("member")
        if where == "list":
            if not any(owner.casefold() == s.casefold() for s in self.schemas):
                return None
            return owner if table.casefold() == self.table_for(period).casefold() else None
        if owner.casefold() != self.schema_for(None).casefold():
            return None
        return owner if table.casefold() == self.table_for(period).casefold() else None

    def taken(self, code: str) -> bool:
        """Whether a member is loaded: chosen (pattern) or listed, not excluded."""
        key = code.casefold()
        if key in {c.casefold() for c in self.exclude}:
            return False
        if self.member_in in ("schema", "table"):
            return key in {c.casefold() for c in self.include}
        return True

    def expected_codes(self) -> list[str]:
        """The members a run must find."""
        if self.member_in in ("schema", "table"):
            codes = list(self.include)
        elif self.schemas:
            codes = list(self.schemas)
        else:
            codes = [self.schema_for(None)]
        return [c for c in codes if self.taken(c)]

    @property
    def label(self) -> str:
        """What a person reads as the source: ``CCS_{member}.DANHBA_{MMYYYY}@BI_BILLING``."""
        if self.schemas:
            owner = self.schemas[0] if len(self.schemas) == 1 else "{" + ",".join(self.schemas) + "}"
        else:
            owner = self.schema_ or ""
        return f"{owner}.{self.table}" + (f"@{self.db_link}" if self.db_link else "")

    def window_bounds(self) -> Optional[tuple[int, int]]:
        """Start and end of the batch window in minutes after midnight."""
        if not self.window:
            return None
        start, end = self.window.split("-")
        to_min = lambda t: int(t[:2]) * 60 + int(t[3:])  # noqa: E731
        return to_min(start), to_min(end)

    def inside_window(self, minute_of_day: int) -> bool:
        bounds = self.window_bounds()
        if bounds is None:
            return True
        start, end = bounds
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
) -> dict[str, Any]:
    """The configuration after taking members in or leaving them out.

    ``add`` takes a member in ("Đưa vào"); ``remove`` stops loading it but
    keeps warning when it shows up; ``exclude`` stops both ("Bỏ qua"). The
    result is validated like any saved configuration.
    """
    out = legacy_keys(raw)
    key = str.casefold
    # A code typed in another case is the member already known.
    known = {key(c): c for c in [*out.get("exclude", []), *out.get("include", [])]}
    spell = lambda c: known.get(key(c), c)  # noqa: E731
    dropped = {key(c) for c in remove} | {key(c) for c in exclude}
    taken = {key(c) for c in add}
    include = [c for c in out.get("include", []) if key(c) not in dropped]
    include += [spell(c) for c in add if key(c) not in {key(i) for i in include}]
    out["include"] = include
    kept = [c for c in out.get("exclude", []) if key(c) not in taken]
    kept += [spell(c) for c in exclude if key(c) not in {key(k) for k in kept}]
    out["exclude"] = sorted(kept, key=key)
    return parse_config(out).model_dump(exclude_none=True)
