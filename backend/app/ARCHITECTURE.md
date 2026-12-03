# Backend Architecture — Vertical Slice + Legacy Core

> Đọc file này trước khi thêm/sửa code backend. Mục tiêu: biết **đặt code mới ở đâu** cho nhất quán.

## TL;DR — Quy tắc đặt code

| Tình huống | Đặt ở đâu |
|---|---|
| **Feature MỚI** (bất kỳ) | `app/modules/<feature>/` — vertical slice đầy đủ |
| Sửa core gốc đang có (auth, users, connections, pipelines, query, catalog, reconciliation) | Sửa tại chỗ trong flat `app/{api,services,repositories,models,schemas}/` — **KHÔNG migrate sang modules/ trừ khi được yêu cầu rõ** |
| Thêm 1 file vào flat `app/services/` cho feature mới | ❌ KHÔNG — tạo module thay vì thế |

## Hai paradigm cùng tồn tại (cố ý, migrate dở)

Dự án bắt đầu theo **layered** (flat), từ ~Phase 4 chuyển sang **vertical slice** (`modules/`). Cả hai đều **active** — không xoá cái nào.

### 1. Flat layered — CORE GỐC (legacy nhưng vẫn chạy)

```
app/api/v1/*.py        # routers: auth, users, pat, connections, catalog, pipelines (+ backfills, operations), query, reconciliation, admin_*
app/services/*.py      # business logic — pipeline_service, pipeline_run_service, query_service, ...
app/repositories/*.py  # DB access (PG asyncpg)
app/models/*.py        # SQLAlchemy models
app/schemas/*.py       # Pydantic DTOs
```

→ Đây là M1–M5 nguyên bản. **Sửa được, nhưng KHÔNG thêm feature mới vào đây.**

### 2. Vertical slice — CHUẨN HIỆN TẠI (`app/modules/<feature>/`)

Mỗi module tự chứa toàn bộ slice của 1 feature:

```
app/modules/<feature>/
├── __init__.py
├── api.py          # APIRouter — endpoints của feature
├── service.py      # business logic
├── repository.py   # DB access (nếu cần)
├── schemas.py      # Pydantic DTOs
├── models.py       # SQLAlchemy models (nếu feature có bảng riêng)
└── exceptions.py   # custom exceptions của feature
```

Module hiện có: `audit, monitoring, notifications, period_audit, pipeline (readiness), role_access, search, settings`.


## Router wiring

Mọi router gắn trong `app/main.py` với prefix `/api/v1`:

```python
# flat core
from app.api.v1 import pipelines as pipelines_router
app.include_router(pipelines_router.router, prefix="/api/v1")

# module
from app.modules.monitoring.api import router as monitoring_router
app.include_router(monitoring_router, prefix="/api/v1")
```

→ Tạo module mới: viết `api.py` export `router`, rồi `include_router` trong `main.py`.

## Các quy tắc bất biến

- **ASYNC toàn bộ** (asyncpg/aiomysql/AsyncSession/httpx.AsyncClient).
- **Custom exceptions** trong service — KHÔNG raise `HTTPException` ở service layer.
- **≤300 dòng/file** — tách nếu vượt.
- **2 DB engine tách bạch**: `platform_engine` (PG) vs `lakehouse_engine` (StarRocks) — KHÔNG mix.
- **structlog** — không `print()`.

## Backlog refactor (CHƯA làm)

Gộp dần flat `services/pipeline_*`, `repositories/`, `api/v1/` vào `modules/` để 1 paradigm duy nhất. Rủi ro cao (đụng import + test) → làm từng module có test bảo vệ, KHÔNG làm hàng loạt.
