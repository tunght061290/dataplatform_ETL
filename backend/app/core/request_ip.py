"""Trustworthy client-IP resolution (BUG-FIX 2026-05-16).

Trước fix: hai chỗ `_client_ip` (auth.py + middleware/audit.py) blindly tin
`X-Forwarded-For` header → bất cứ client nào cũng có thể spoof IP nguồn
trong audit log + login throttle. Vi phạm compliance bank/healthcare vì
không truy được kẻ tấn công thật.

Sau fix: chỉ tin XFF khi peer (request.client.host) nằm trong CIDR set
`settings.TRUSTED_PROXIES`. Default empty → KHÔNG bao giờ tin XFF, dùng
peer IP. Khi deploy sau reverse proxy, ops set TRUSTED_PROXIES qua env.
"""
from __future__ import annotations

from ipaddress import ip_address, ip_network
from typing import Optional

import structlog
from starlette.requests import Request

from app.core.config import settings

logger = structlog.get_logger(__name__)


def _parse_trusted_networks() -> list:
    nets = []
    raw = (settings.TRUSTED_PROXIES or "").strip()
    if not raw:
        return nets
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        try:
            if "/" in item:
                nets.append(ip_network(item, strict=False))
            else:
                # Single IP — wrap thành /32 hoặc /128 theo family.
                addr = ip_address(item)
                suffix = "/32" if addr.version == 4 else "/128"
                nets.append(ip_network(f"{item}{suffix}"))
        except ValueError as exc:
            # [P2-3 / 2026-05-28] Trước đây silent-skip → ops nhập sai IPv6
            # CIDR (vd `fe80::/64x`) không biết XFF không được trust → tưởng
            # spoof guard active nhưng thực ra không. Log WARN với entry cụ
            # thể để dò trên Kibana. Vẫn KHÔNG raise (không kill boot).
            logger.warning(
                "trusted_proxy_entry_invalid",
                entry=item,
                error=str(exc),
                hint="check TRUSTED_PROXIES env (IPv4/IPv6 CIDR or single IP)",
            )
            continue
    return nets


_TRUSTED_CACHE: Optional[list] = None


def _trusted() -> list:
    global _TRUSTED_CACHE
    if _TRUSTED_CACHE is None:
        _TRUSTED_CACHE = _parse_trusted_networks()
    return _TRUSTED_CACHE


def get_client_ip(request: Request) -> Optional[str]:
    """Return trustworthy client IP.

    Logic:
    1. Nếu không có peer (request.client) → None.
    2. Nếu TRUSTED_PROXIES empty → trả peer (KHÔNG đọc XFF).
    3. Nếu peer KHÔNG ở trong trusted set → trả peer (chống spoof từ
       client public).
    4. Nếu peer trusted → đọc XFF leftmost (original client). Nếu XFF
       không hợp lệ → fallback peer.
    """
    peer = request.client.host if request.client else None
    if not peer:
        return None

    nets = _trusted()
    if not nets:
        return peer

    try:
        peer_ip = ip_address(peer)
    except ValueError:
        return peer

    if not any(peer_ip in net for net in nets):
        return peer

    fwd = request.headers.get("x-forwarded-for")
    if fwd:
        candidate = fwd.split(",")[0].strip()
        try:
            ip_address(candidate)
            return candidate
        except ValueError:
            pass
    return peer
