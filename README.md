# dataplatform_ETL

Nền tảng ETL batch: đọc dữ liệu từ các hệ thống nguồn (Oracle, SQL Server,
MySQL/PostgreSQL, tệp qua SSH/SFTP…), nạp vào lake Iceberg bằng SeaTunnel, và
truy vấn bằng StarRocks. Có giao diện web để cấu hình, chạy, giám sát và đối soát.

```
 Nguồn (Oracle, SQL Server, MySQL, PostgreSQL, SSH/SFTP)
        │  đọc song song, chia phần theo khoá
        ▼
 SeaTunnel Zeta (1..n node) ───► Iceberg (REST catalog + S3/MinIO) ◄─── StarRocks (SQL)
        ▲                                 ▲
        │ gửi job, theo dõi               │ công bố, thay dải, dọn snapshot
 ┌──────┴─────────────────────────────────┴──────────────────────────┐
 │ Stack này (docker compose): nginx · API (FastAPI) · worker (arq)    │
 │ Dagster daemon + webserver · PostgreSQL (metadata) · Redis           │
 └───────────────────────────────────────────────────────────────────────┘
```

## Chức năng

- **Kết nối nguồn**: kiểm tra thật (kèm giới hạn phiên của tài khoản Oracle),
  mật khẩu mã hoá AES-256-GCM, chỉ cho phép dải mạng nguồn đã khai báo.
- **Quét danh mục nguồn**: bảng, cột, kiểu dữ liệu, theo lịch hoặc khi test kết nối.
- **Pipeline batch** (wizard 4 bước): nhiều bảng một pipeline, chế độ Đầy đủ hoặc
  Nạp bù theo cột mốc (ngày, số, YYYYMMDD…), lọc `where`, đổi tên/kiểu cột,
  chia đọc song song (khoá số, ROWID, phân vùng), mỗi bảng một job độc lập.
- **Lịch chạy**: cron, chạy sau pipeline khác, cổng sẵn sàng theo cờ nguồn,
  tự chạy bù lượt lịch bị lỡ, tự thử lại một lần khi lỗi tạm thời.
- **Nạp bù theo dải / chiến dịch**: xoá đúng dải ở đích rồi nạp lại (giới hạn
  trong phạm vi `where` của bảng), chạy tuần tự, tạm dừng khi lỗi.
- **Công bố an toàn**: ghi vào nhánh tạm của Iceberg, công bố khi đủ số dòng,
  giữ tag rollback.
- **Đối soát** nguồn ↔ đích theo ngày nghiệp vụ (bật theo từng pipeline).
- **Cờ đồng bộ** (bảng SYNC_FLAG trên StarRocks) cho hệ thống hạ nguồn.
- **Nạp tệp qua SSH/SFTP** (snapshot theo thư mục, kiểu HRM).
- **SQL Workspace** trên StarRocks: chỉ đọc theo vai trò, lịch sử, xuất CSV/XLSX.
- **Giám sát**: tổng quan, lượt chạy, sức khoẻ hệ thống (nhịp tim tiến trình,
  OOM-kill), cảnh báo Telegram theo nhóm/tuyến, bản tin hằng ngày.
- **Quản trị**: người dùng, vai trò, LDAP, nhật ký kiểm toán, sao lưu metadata hằng ngày.

## Bắt đầu nhanh

```bash
cp .env.example .env && chmod 600 .env      # điền mọi <...>  (docs/CONFIG.md)
docker compose --env-file .env build        # build image backend + web (SPA + nginx)
docker compose --env-file .env up -d
```

Hoặc dùng `Makefile`: `make build && make up && make ready`.

Triển khai máy không có Internet (air-gap):

```bash
./scripts/package-release.sh 1.0.0          # tạo dist/dataplatform_ETL-v1.0.0-offline.tar.gz
# Copy sang máy đích, giải nén rồi chạy:
./install-offline.sh
cp .env.example .env && chmod 600 .env
docker compose --env-file .env up -d --no-build
```

Mở `http://<host>:<HTTP_PORT>`, đăng nhập `admin` bằng mật khẩu trong
`ADMIN_INITIAL_PASSWORD` (hoặc tệp `backend/keys/initial_admin_password`), đổi mật khẩu.

## Tài liệu

| Tài liệu | Dành cho |
|---|---|
| [docs/KIEN_TRUC_NEN_TANG.md](docs/KIEN_TRUC_NEN_TANG.md) | Kiến trúc tổng thể, sơ đồ luồng dữ liệu, từ điển dịch vụ, khái niệm & Q&A kỹ thuật (dùng khi trình chiếu/demo) |
| [docs/DEPLOY.md](docs/DEPLOY.md) | Cài đặt: máy chủ, đường mạng, StarRocks, SeaTunnel, stack ứng dụng |
| [docs/CONFIG.md](docs/CONFIG.md) | Ý nghĩa từng biến trong `.env` |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Vận hành: chạy lại, nạp bù, sao lưu, nâng cấp, lỗi thường gặp |
| [docs/HUONG_DAN_SU_DUNG_ETL_HUB.docx](docs/HUONG_DAN_SU_DUNG_ETL_HUB.docx) | Hướng dẫn sử dụng giao diện, có ảnh chụp từng bước |
| [docs/GIOITHIEU_ETL_HUB_v2.pptx](docs/GIOITHIEU_ETL_HUB_v2.pptx) | Slide giới thiệu nền tảng và kiến trúc |
| [docs/KICH_BAN_DEMO.md](docs/KICH_BAN_DEMO.md) | Kịch bản demo/kiểm thử theo loại nguồn, kèm kết quả mong đợi |
| [docs/KHAO_SAT_POC_TRIEN_KHAI.md](docs/KHAO_SAT_POC_TRIEN_KHAI.md) | Phiếu khảo sát hiện trường, phương án chạy POC (2–3 tuần) và kế hoạch triển khai Production sau trúng thầu |
| [deploy/digest/README.md](deploy/digest/README.md) | Bản tin Telegram hằng ngày |

## Cấu trúc

| Thư mục | Nội dung |
|---|---|
| `backend/app` | API FastAPI, dịch vụ, tác vụ worker |
| `backend/orchestration` | Dagster: job nạp, sensor lịch/thử lại/đối soát, dọn lake |
| `backend/alembic` | Migration PostgreSQL (chạy tự động khi API khởi động) |
| `backend/tests` | Bộ test (pytest) |
| `frontend` | Giao diện React + TypeScript (Vite) |
| `seatunnel` | Image và compose cho node SeaTunnel |
| `deploy/digest` | Bản tin Telegram hằng ngày (systemd timer) |
| `nginx` | Cấu hình reverse proxy cho UI + API trên một cổng |
| `scripts` | Khởi tạo DB, tạo JWT key, đóng gói bản phát hành offline (`package-release.sh`) |
