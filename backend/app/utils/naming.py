"""Slug + truncate-with-hash helpers for technical identifiers (C1-C6 2026-05-18).

Tách display-name (cho user, có thể chứa Unicode/VN diacritics) khỏi
technical-key (slug) — slug dùng để build sink table name, FQN, file
paths. Display name có thể đổi tự do; slug bất biến sau khi pipeline
phụ thuộc.
"""
import hashlib
import re
import unicodedata

_VN_MAP = str.maketrans({"đ": "d", "Đ": "d"})
_SLUG_BAD = re.compile(r"[^a-z0-9]+")
_SLUG_RE = re.compile(r"^[a-z][a-z0-9_]{1,29}$")


def slugify(text: str, *, max_length: int = 30) -> str:
    """Lowercase ASCII slug. VN diacritics → ASCII. Non [a-z0-9] → _.

    - Collapses repeated underscores.
    - Strips leading/trailing underscores.
    - Guarantees leading letter by prefixing 'c_' if input starts with digit.
    - Empty / unmappable input → 'c_unnamed'.
    """
    if not text:
        return "c_unnamed"
    s = text.strip().lower().translate(_VN_MAP)
    # NFKD + strip combining marks: "kế toán" -> "ke toan"
    s = unicodedata.normalize("NFKD", s)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = _SLUG_BAD.sub("_", s).strip("_")
    s = re.sub(r"_+", "_", s)
    if not s:
        return "c_unnamed"
    if not s[0].isalpha():
        s = "c_" + s
    out = s[:max_length].rstrip("_")
    return out or "c_unnamed"


def is_valid_slug(s: str) -> bool:
    """Match DB CHECK constraint `^[a-z][a-z0-9_]{1,29}$`."""
    return bool(_SLUG_RE.match(s))


def effective_sink_table_prefix(connection: object) -> str:
    """Return the business sink prefix, falling back for legacy/test objects.

    ``slug`` remains the unique operational identity used by connectors and
    Kafka topics. ``sink_table_prefix`` is allowed to be shared by multiple
    connections from the same business system.
    """
    prefix = getattr(connection, "sink_table_prefix", None)
    slug = getattr(connection, "slug", "")
    return str(prefix or slug or "").strip()


def truncate_with_hash(name: str, *, max_length: int = 63) -> str:
    """Deterministic truncate. Same input → same output.

    - len(name) <= max_length → return as-is.
    - Else: keep first (max_length - 6) chars + '_' + 5-char md5 hex prefix.
    - Total length stays exactly max_length.
    """
    if len(name) <= max_length:
        return name
    digest = hashlib.md5(name.encode("utf-8")).hexdigest()[:5]
    keep = max_length - 6  # 1 underscore + 5 hex
    return f"{name[:keep]}_{digest}"
