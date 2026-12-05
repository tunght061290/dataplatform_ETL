# Cấu hình (`.env`)

`.env` chứa mật khẩu: `chmod 600 .env`, không đưa vào git. Mọi lệnh compose cần
`--env-file .env`. Đổi `.env` xong: `docker compose --env-file .env up -d` (chỉ các
container có thay đổi được tạo lại; xem [OPERATIONS.md](OPERATIONS.md) mục Nâng cấp
về việc không khởi động lại khi đang có lượt chạy).

Cấu hình Telegram, SMTP, LDAP, thương hiệu và phân luồng cảnh báo nằm trong UI
(Cài đặt → Cấu hình hệ thống), không nằm trong `.env`.

## Bắt buộc

| Biến | Ý nghĩa |
|---|---|
| `POSTGRES_PASSWORD` | Mật khẩu PostgreSQL của stack. Phải trùng trong `DATABASE_URL`, `DATABASE_URL_SYNC`, `DAGSTER_PG_URL` |
| `REDIS_PASSWORD` | Mật khẩu Redis. Phải trùng trong `REDIS_URL` |
| `SECRET_KEY` | 64 ký tự hex (`openssl rand -hex 32`) |
| `AES_KEY` | 64 ký tự hex. Mã hoá mật khẩu kết nối nguồn. **Không bao giờ đổi** khi đã có kết nối; lưu bản sao an toàn |
| `CORS_ORIGINS`, `APP_BASE_URL` | URL người dùng mở UI, ví dụ `http://etl.congty.local` |
| `INTERNAL_DB_ALLOWED_CIDRS` | Các dải mạng chứa CSDL nguồn, ví dụ `10.10.0.0/16,10.20.0.0/16`. Test kết nối tới địa chỉ nội bộ ngoài các dải này bị chặn (loopback, link-local, mạng Docker luôn bị chặn). Giữ `ALLOW_INTERNAL_DB_TEST=false`; `true` bỏ hẳn kiểm tra này, chỉ dùng khi phát triển |
| `STARROCKS_URL` | `mysql+aiomysql://<user>:<pass>@<fe>:9030` — tài khoản không phải root (docs/DEPLOY.md mục 4) |
| `STARROCKS_FE_HTTP_HOST`, `STARROCKS_FE_HTTP_PORT` | FE HTTP (8030) để kiểm sức khoẻ |
| `STARROCKS_ICEBERG_CATALOG` | Tên external catalog Iceberg trong StarRocks |
| `ICEBERG_REST_URI`, `ICEBERG_REST_WAREHOUSE`, `ICEBERG_REST_TOKEN` | REST catalog (token để trống nếu không dùng) |
| `S3_ENDPOINT`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | Object store của lake |
| `SEATUNNEL_API_URL` | `http://<node seatunnel>:5801` |
| `LAKE_INGEST_NAMESPACE` | Namespace Iceberg mặc định cho pipeline mới |

## Tài khoản admin đầu tiên

| Biến | Ý nghĩa |
|---|---|
| `ADMIN_INITIAL_PASSWORD` | Mật khẩu `admin` khi tạo lần đầu. Để trống: sinh ngẫu nhiên, ghi vào `backend/keys/initial_admin_password` (quyền 600). Chỉ dùng khi tài khoản chưa tồn tại |

## Stack

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `APP_VERSION` | `1.0.0` | Tag phiên bản image `backend` và `web` |
| `STACK_PREFIX` | `etl` | Tiền tố tên container/volume/network. Hai stack trên một máy cần hai tiền tố |
| `HTTP_PORT`, `HTTP_BIND` | `80`, `0.0.0.0` | Cổng UI + API |
| `API_WORKERS` | `4` | Số tiến trình uvicorn |
| `KEYS_HOST_DIR` | `./backend/keys` | Thư mục trên máy chủ lưu cặp khoá RSA JWT và tệp mật khẩu admin khởi tạo |
| `PG_HOST_PORT`, `DAGSTER_HOST_PORT` | `5432`, `3000` | Cổng 127.0.0.1 cho PostgreSQL và Dagster UI |
| `API_MEM_LIMIT`, `WORKER_MEM_LIMIT`, `DAGSTER_MEM_LIMIT` | `3G`, `3G`, `8G` | Giới hạn bộ nhớ container ứng dụng |
| `PG_MEM_LIMIT`, `REDIS_MEM_LIMIT`, `NGINX_MEM_LIMIT` | `4G`, `1536M`, `512M` | Giới hạn bộ nhớ PostgreSQL, Redis, Nginx |
| `PG_SHARED_BUFFERS`, `PG_EFFECTIVE_CACHE_SIZE`, `REDIS_MAXMEMORY` | `2GB`, `6GB`, `1gb` | Tinh chỉnh PostgreSQL/Redis |
| `BACKEND_IMAGE`, `WEB_IMAGE` | `dataplatform-etl-{backend,web}:${APP_VERSION}` | Tên image backend và web (khi dùng registry nội bộ hoặc bản offline) |
| `APP_TIMEZONE` | `Asia/Ho_Chi_Minh` | Múi giờ lịch chạy và hiển thị. Cột thời gian trong DB luôn là UTC |
| `TRUSTED_PROXIES`, `FORWARDED_ALLOW_IPS` | `172.16.0.0/12` | Proxy được tin header X-Forwarded-For (mạng Docker của nginx) |
| `AUTH_COOKIE_SECURE` | `false` | Đặt `true` khi chạy HTTPS |
| `JWT_ACCESS_TOKEN_EXPIRE_MINUTES`, `JWT_REFRESH_TOKEN_EXPIRE_DAYS` | `15`, `1` | Thời hạn token truy cập (phút) và token làm mới (ngày). Không dùng quá thời hạn làm mới thì phải đăng nhập lại |

## Sao lưu metadata

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `METADATA_BACKUP_HOST_DIR` | `./backups/postgres` | Thư mục trên máy chủ nhận bản dump hằng ngày (01:40 giờ VN) |
| `METADATA_BACKUP_RETENTION` | `14` | Số bản giữ lại cho mỗi CSDL |

## SeaTunnel và đọc nguồn

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `SEATUNNEL_BATCH_TAG_FILTER` | trống | JSON, ví dụ `{"dp_egress":"all_sources"}`: chỉ chạy job trên node có `member-attributes` khớp |
| `SEATUNNEL_CLUSTER_EXPECTED_MEMBERS` | `2` | Số node của cụm. Ít hơn thì Sức khoẻ hệ thống báo SeaTunnel suy giảm. Đặt `1` khi chỉ có một node |
| `BATCH_SOURCE_DEFAULT_READER_BUDGET` | `8` | Số luồng đọc mặc định của một pipeline |
| `BATCH_SOURCE_MAX_READER_BUDGET` | `10` | Trần luồng đọc đồng thời trên một nguồn (mọi pipeline cộng lại) |
| `BATCH_TABLE_JOBS_PIPELINES` | `*` | `*` = mỗi bảng một job SeaTunnel độc lập (khuyến nghị) |
| `BATCH_TABLE_JOBS_MAX_PARALLEL` | `8` | Số job bảng chạy song song trong một lượt |
| `SEATUNNEL_NO_PROGRESS_TIMEOUT_SEC` | `1800` | Dừng job không tiến triển sau thời gian này |
| `JDBC_SOURCE_READ_TIMEOUT_MS` | `600000` | Timeout đọc JDBC |

## Hành vi batch

| Biến | Mặc định (.env.example) | Ý nghĩa |
|---|---|---|
| `BATCH_PARTIAL_SUCCESS_ENABLED` | `true` | Lượt có bảng lỗi vẫn công bố các bảng thành công |
| `BATCH_PARTIAL_SUCCESS_AUTO_RETRY_ENABLED` | `true` | Tự chạy lại các bảng lỗi |
| `BATCH_FRESHNESS_RECONCILE_ENABLED` | `true` | Tự chạy bù lượt lịch không tạo được lượt chạy |
| `BATCH_TABLE_STATUS_REFRESH_SEC` | `10` | Chu kỳ (giây) cập nhật trạng thái từng bảng khi lượt đang chạy |
| `BATCH_READINESS_SCHEDULE_WAIT_MINUTES` | `540` | Lượt lịch chờ cờ nguồn tối đa bao lâu |
| `BATCH_BACKFILL_QUIET_WINDOW` | `00:00-07:30` | Chiến dịch nạp bù nhường giờ này cho lịch chính |
| `LAKE_MONTH_END_RETENTION` | trống | `BẢNG:CỘT,...`: tháng đã qua chỉ giữ ngày cuối tháng |
| `PERIOD_AUDIT_MODE`, `PERIOD_AUDIT_SOURCES` | `off`, trống | Kiểm lại kỳ đã nạp với nguồn: `off` / `report` / `repair` |

## Quét danh mục nguồn

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `CATALOG_SCHEDULE_ENABLED` | `true` | Giá trị bật/tắt ban đầu. Sau khi lưu trong Cài đặt → Quét nguồn thì giá trị đã lưu được dùng |
| `CATALOG_SCHEDULE_CRON` | `0 1 * * *` | Lịch quét ban đầu (giờ `APP_TIMEZONE`; không đặt biến: mỗi 6 giờ). Sau khi lưu trong Cài đặt → Quét nguồn thì lịch đã lưu được dùng. Bộ lập lịch kiểm tra mỗi 5 phút nên thay đổi có hiệu lực trong vòng 5 phút, không cần khởi động lại |

## Cờ đồng bộ

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `SYNC_FLAG_ENABLED` | `true` | Ghi bảng `SYNC_FLAG`/`SYNC_FLAG_HIST` trên StarRocks sau mỗi lượt. Tắt nếu không có hệ thống hạ nguồn đọc cờ |
| `SYNC_FLAG_DATABASE` | trống | Database native StarRocks chứa bảng cờ (trống = `LAKE_INGEST_NAMESPACE`). Lab dùng `mart` để tách bảng cờ khỏi dữ liệu nguồn ở `iceberg_catalog.raw`; cấp quyền theo docs/DEPLOY.md mục 4 |
| `SYNC_FLAG_ORACLE_ENABLED` | `false` | Ghi thêm một bản cờ sang Oracle (bảng `TBL_SYNC_FLAG_SR*`) |
| `BATCH_QUALITY_LOG_CONNECTION_ID` | trống | Kết nối Oracle nhận nhật ký chất lượng nạp tệp SSH (tuỳ chọn) |

## Cảnh báo và giám sát

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `TELEGRAM_SYSTEM_LABEL` | `ETL` | Tên ở đầu mỗi tin cảnh báo |
| `TELEGRAM_BOT_TOKEN`, `HEALTH_ALERT_CHAT_ID` | trống | Đường dự phòng gửi cảnh báo hạ tầng khi PostgreSQL chết. Nếu đặt trùng nhóm đã cấu hình trên UI, tin hạ tầng có thể đến hai lần |
| `PROMETHEUS_HOST` | trống | Prometheus (chỉ số máy chủ, quy tắc PromQL). Trống = các thẻ đó ẩn |
| `MONITORING_HOST_SERVICES` | trống | JSON: dịch vụ chạy trên mỗi máy (theo nhãn `instance` của node_exporter) |
| `ES_URL` | trống | Elasticsearch cho lịch sử truy vấn (trống = dùng PostgreSQL) |
| `RETENTION_PROFILE` | `prod` (khi `ENVIRONMENT=production`) | `prod` = giữ lâu hơn cho các job dọn PostgreSQL (OPERATIONS.md) |

## SQL Workspace

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `QUERY_AUTO_LIMIT` | `500` | LIMIT tự thêm cho vai trò phân tích |
| `QUERY_MAX_ROWS_RETURNED` | `50000` | Trần số dòng trả về |
| `QUERY_TIMEOUT_DEFAULT_SECONDS`, `QUERY_TIMEOUT_ADMIN_SECONDS` | `60`, `300` | Thời gian chạy tối đa |

## Thường giữ nguyên mặc định

Các biến dưới đây có sẵn trong `.env.example`, chỉ đổi khi biết rõ lý do.

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER` | `postgres`, `5432`, `etl_admin` | PostgreSQL trong stack. Đổi `POSTGRES_USER` thì sửa cả các `DATABASE_URL*`, `DAGSTER_PG_URL` |
| `DAGSTER_HOME`, `DAGSTER_GRAPHQL_URL` | `/app/orchestration`, `http://dagster-webserver:3000/graphql` | Thư mục và địa chỉ Dagster bên trong mạng Docker |
| `JWT_PRIVATE_KEY_PATH`, `JWT_PUBLIC_KEY_PATH`, `JWT_ALGORITHM` | `/app/keys/private.pem`, `/app/keys/public.pem`, `RS256` | Khoá ký phiên đăng nhập, tự sinh lần đầu vào `backend/keys/` (quyền 600) |
| `BCRYPT_ROUNDS` | `12` | Độ khó băm mật khẩu người dùng |
| `AUTH_COOKIE_SAMESITE` | `lax` | Thuộc tính SameSite của cookie đăng nhập |
| `DEBUG`, `LOG_LEVEL`, `LOG_FORMAT` | `false`, `INFO`, `json` | Ghi log |
| `DATALAKE_DIALECT` | `starrocks` | Máy truy vấn lake. Giữ `starrocks` — cấu hình duy nhất đã được kiểm thử |
| `ALLOW_INTERNAL_DB_TEST` | `false` | `true` bỏ kiểm tra dải mạng khi test kết nối — chỉ dùng khi phát triển |
