# Triển khai

## 1. Thành phần và máy chủ

| Thành phần | Chạy ở đâu | Gợi ý cấu hình |
|---|---|---|
| Stack ứng dụng (repo này): nginx, API, worker, Dagster, PostgreSQL, Redis | 1 máy Linux có Docker 24+ và Compose v2 | 8 vCPU, 32 GB RAM, 200 GB SSD |
| SeaTunnel Zeta 2.3.13 | 1..n máy (`seatunnel/`) | mỗi node 8+ vCPU, 32–48 GB RAM |
| StarRocks 3.3+ (FE + BE/CN) | có sẵn của khách hàng | — |
| Iceberg REST catalog | có sẵn (Lakekeeper, Polaris, Gravitino…) | — |
| Object store S3 (MinIO…) | có sẵn | — |

Bộ nhớ của stack ứng dụng do các biến `*_MEM_LIMIT` giới hạn (mặc định API 3G,
worker 3G, Dagster daemon 8G, webserver 8G). Một lượt chạy pipeline thực thi bên
trong container Dagster, nên giới hạn đó cũng chặn một lượt chạy bị phình bộ nhớ.

Phiên bản đang chạy trong môi trường lab (11/2026): PostgreSQL 16.16, Redis 8.12,
nginx 1.30.8, Dagster 1.13.31 (ghim trong `docker-compose.yml` và
`backend/requirements.txt`); StarRocks 4.1.8, Lakekeeper 0.15.1, MinIO
RELEASE.2024-10-13 (hạ tầng ngoài repo).

Lưu ý khi tự dựng hạ tầng lake:

- **MinIO** bản cộng đồng đã ngừng phát triển và image không còn trên Docker Hub
  (từ 09/2026): máy mới không pull được nữa. Dùng image đã lưu sẵn, hoặc một S3
  tương thích khác. SeaweedFS 4.55 đã chạy thử đạt với Lakekeeper, PyIceberg,
  SeaTunnel và StarRocks (ghi chậm hơn MinIO khoảng 30–60% trên một node).
- **Lakekeeper 0.15 + MinIO RELEASE.2024-10**: lệnh xoá hàng loạt của Lakekeeper
  không gửi header `Content-MD5`, MinIO bản này từ chối, nên xoá bảng (purge) để lại
  tệp. Bật `legacy-md5-behavior: true` trong storage profile của warehouse.

## 2. Đường mạng cần mở

| Từ | Tới | Cổng | Để làm gì |
|---|---|---|---|
| Người dùng | máy ứng dụng | `HTTP_PORT` | UI + API |
| Máy ứng dụng | SeaTunnel | 5801 | gửi job, theo dõi |
| Máy ứng dụng | Iceberg REST, S3 | 8181 / 9000 (tuỳ hệ thống) | công bố, thay dải, dọn snapshot |
| Máy ứng dụng | StarRocks FE | 9030, 8030 | SQL Workspace, cờ đồng bộ, đối soát |
| Máy ứng dụng | CSDL nguồn | cổng nguồn | quét danh mục, kiểm cờ sẵn sàng, đếm đối soát |
| SeaTunnel | CSDL nguồn, Iceberg REST, S3 | như trên | đọc nguồn, ghi lake |
| SeaTunnel ↔ SeaTunnel | — | 5801 | cụm Hazelcast |
| Máy ứng dụng | api.telegram.org | 443 | cảnh báo (tuỳ chọn) |

## 3. Đóng gói & Build image

Cả `backend` và `web` (React SPA + Nginx) đều được đóng gói bằng multi-stage
Dockerfile: mã nguồn và giao diện được bake sẵn vào image gắn phiên bản
(`APP_VERSION`, mặc định `1.0.0`), chạy bằng user non-root (`appuser`), không chứa
compiler hay bộ test.

Build cần Internet (Debian apt, download.oracle.com cho Instant Client 19,
Maven cho ojdbc8, PyPI, npm trên Node 24 LTS). Nếu máy chủ triển khai không ra
Internet (air-gap), đóng gói trọn bộ ở máy có Internet rồi chuyển sang:

```bash
./scripts/package-release.sh 1.0.0
# Tạo ra: dist/dataplatform_ETL-v1.0.0-offline.tar.gz (+ .sha256)
# Gồm toàn bộ image (backend, web, postgres, redis, autoheal, seatunnel),
# docker-compose.yml, .env.example, nginx.conf, scripts, docs và install-offline.sh.
```

Trên máy đích không có Internet:

```bash
sha256sum -c dataplatform_ETL-v1.0.0-offline.tar.gz.sha256
tar -xzf dataplatform_ETL-v1.0.0-offline.tar.gz && cd dataplatform_ETL-v1.0.0
./install-offline.sh
cp .env.example .env && chmod 600 .env     # điền mọi <...> — docs/CONFIG.md
docker compose --env-file .env up -d --no-build
```

Image backend dùng Oracle Instant Client **basic** (đầy đủ), không phải basic lite:
bản lite không có bộ ký tự cũ (ví dụ VN8VN3) và báo ORA-28547.

## 4. StarRocks

1. Catalog Iceberg trỏ cùng REST catalog (tên khớp `STARROCKS_ICEBERG_CATALOG`):

   ```sql
   CREATE EXTERNAL CATALOG iceberg_catalog PROPERTIES (
     "type" = "iceberg",
     "iceberg.catalog.type" = "rest",
     "iceberg.catalog.uri" = "http://<iceberg-rest>:8181",
     "iceberg.catalog.warehouse" = "<warehouse>",
     "aws.s3.endpoint" = "http://<s3>:9000",
     "aws.s3.access_key" = "<key>",
     "aws.s3.secret_key" = "<secret>",
     "aws.s3.enable_path_style_access" = "true"
   );
   ```

2. Tài khoản cho nền tảng (không dùng root, vì SQL Workspace chạy bằng tài khoản này):

   ```sql
   CREATE USER 'etl_app'@'%' IDENTIFIED BY '<mật khẩu>';
   GRANT USAGE ON CATALOG iceberg_catalog TO USER 'etl_app'@'%';
   SET CATALOG iceberg_catalog;
   GRANT SELECT ON ALL TABLES IN ALL DATABASES TO USER 'etl_app'@'%';
   -- REFRESH: sau khi công bố, nền tảng chạy REFRESH EXTERNAL TABLE để StarRocks
   -- thấy dữ liệu mới. Thiếu quyền này lệnh thất bại không báo lỗi.
   GRANT REFRESH ON ALL TABLES IN ALL DATABASES TO USER 'etl_app'@'%';
   SET CATALOG default_catalog;
   GRANT OPERATE ON SYSTEM TO USER 'etl_app'@'%';
   -- Database native cho bảng cờ đồng bộ: tên = SYNC_FLAG_DATABASE (lab dùng `mart`),
   -- hoặc LAKE_INGEST_NAMESPACE khi SYNC_FLAG_DATABASE để trống.
   CREATE DATABASE IF NOT EXISTS mart;
   GRANT ALL ON DATABASE mart TO USER 'etl_app'@'%';
   -- GRANT ALL ON DATABASE không bao gồm quyền trên bảng bên trong:
   GRANT ALL ON ALL TABLES IN DATABASE mart TO USER 'etl_app'@'%';
   ```

   Lệnh `GRANT … IN DATABASE` không nhận tiền tố catalog (`iceberg_catalog.raw`):
   chọn catalog bằng `SET CATALOG` trước, như trên.

3. Bảng cờ đồng bộ (chỉ khi `SYNC_FLAG_ENABLED=true`), sau khi stack đã chạy:

   ```bash
   docker compose --env-file .env exec app-api python -m scripts.create_sync_flag_tables
   ```

## 5. SeaTunnel

Trên mỗi node SeaTunnel (sao chép thư mục `seatunnel/`):

```bash
cp config/hazelcast.yaml.example config/hazelcast.yaml   # điền member-list = IP các node
docker compose -f docker-compose.seatunnel.yml up -d
curl -s http://<node>:5801/hazelcast/rest/maps/running-jobs   # trả [] là đã chạy
```

Dùng image build từ `seatunnel/Dockerfile` (`dataplatform-etl-seatunnel:2.3.13`),
không chạy thẳng `apache/seatunnel:2.3.13`. Image tự build thay ojdbc8, bật REST API
của Hazelcast và gỡ driver openGauss có sẵn trong image gốc. Driver này chiếm tên
lớp `org.postgresql.Driver`, khiến mọi nguồn PostgreSQL lỗi "Protocol error.
Session setup failed".

`SEATUNNEL_HEAP` đặt heap JVM (mặc định 8g). Nếu chỉ một số node tới được nguồn,
gắn `member-attributes` trong `hazelcast.yaml` của các node đó và đặt
`SEATUNNEL_BATCH_TAG_FILTER` tương ứng trong `.env` của stack ứng dụng.

## 6. Stack ứng dụng

Trường hợp build trực tiếp trên máy có Internet (máy offline xem mục 3):

```bash
git clone <repo> /opt/dataplatform_ETL && cd /opt/dataplatform_ETL
cp .env.example .env && chmod 600 .env     # điền mọi <...> — docs/CONFIG.md
docker compose --env-file .env build
docker compose --env-file .env up -d
docker compose --env-file .env ps          # mọi dịch vụ "healthy" sau ~2 phút
```

*(Phát triển / chạy pytest nội bộ dùng thêm override:
`docker compose -f docker-compose.yml -f docker-compose.dev.yml --env-file .env up -d --build`.)*

Lần đầu khởi động, API chạy toàn bộ migration và tạo tài khoản `admin`. Kiểm tra:

```bash
curl -s http://127.0.0.1:${HTTP_PORT:-80}/ready | python3 -m json.tool
```

`postgres`, `redis`, `dagster`, `minio` (hỗ trợ cả MinIO lẫn S3 tương thích như
SeaweedFS/Ceph), `starrocks` đều phải `"ok": true`.

Dagster UI và PostgreSQL chỉ mở trên 127.0.0.1 của máy ứng dụng. Truy cập qua
SSH tunnel: `ssh -L 3000:127.0.0.1:3000 <máy ứng dụng>` rồi mở http://localhost:3000.

Tuỳ chọn: `docker compose --env-file .env --profile autoheal up -d autoheal` để tự
khởi động lại container mất healthcheck (cần quyền Docker socket).

### 6.1. Bật HTTPS / TLS (khuyến nghị cho môi trường thật)

**Cách 1 — TLS ở Load Balancer / HAProxy đứng trước (khuyến nghị khi có HA).**
LB nhận HTTPS :443 và chuyển tiếp tới `http://<app-node>:<HTTP_PORT>` kèm
`X-Forwarded-Proto: https`. Nginx tự gửi HSTS khi thấy header này.

```haproxy
frontend etl_https
    bind :443 ssl crt /etc/haproxy/certs/etl.pem
    http-request set-header X-Forwarded-Proto https
    http-request deny if { path /ready }        # chỉ giám sát nội bộ gọi /ready
    default_backend etl_app
backend etl_app
    option httpchk GET /nginx-health
    server app1 <app-node-1>:80 check
    server app2 <app-node-2>:80 check
```

Để log và audit ghi đúng IP người dùng thay vì IP của LB, thêm vào khối
`server` trong `nginx/nginx.conf` (đổi CIDR theo LB thật):

```nginx
set_real_ip_from <LB-CIDR>;
real_ip_header   X-Forwarded-For;
```

**Cách 2 — TLS ngay tại container `nginx`.** Đặt chứng chỉ vào `./certs/`,
thêm vào dịch vụ `nginx` trong `docker-compose.yml`:
`ports: ["443:443"]` và `volumes: ["./certs:/etc/nginx/certs:ro"]`. Trong
`nginx/nginx.conf`, đổi khối `server { listen 80; ... }` hiện có thành
`listen 443 ssl;` rồi thêm khối chuyển hướng từ :80:

```nginx
server {
    listen 80;
    server_name _;
    location = /nginx-health { return 200 "ok\n"; }   # healthcheck container
    location / { return 301 https://$host$request_uri; }
}

server {
    listen 443 ssl;
    http2 on;                      # nginx ≥ 1.25: không dùng "listen ... http2"
    server_name <domain>;
    ssl_certificate     /etc/nginx/certs/fullchain.pem;
    ssl_certificate_key /etc/nginx/certs/privkey.pem;
    ssl_protocols       TLSv1.2 TLSv1.3;
    # ... giữ nguyên toàn bộ header và các location của khối server cũ ...
}
```

HSTS (`Strict-Transport-Security`) đã có sẵn trong cấu hình và tự bật khi
truy cập qua HTTPS. Healthcheck của container gọi `http://127.0.0.1/nginx-health`
nên khối :80 phải giữ location đó.

Với cả hai cách, đặt trong `.env` rồi `docker compose --env-file .env up -d`:

```bash
AUTH_COOKIE_SECURE=true
CORS_ORIGINS=https://<domain>
APP_BASE_URL=https://<domain>
```

**Endpoint giám sát.** `/nginx-health` và `/livez` mở cho mọi nguồn (dùng cho
health check của LB). `/ready` liệt kê thành phần nội bộ kèm lỗi, nên nginx
chỉ cho phép dải IP nội bộ (127.0.0.1, 10/8, 172.16/12, 192.168/16). Nếu LB
chuyển tiếp traffic từ internet thì chặn thêm `/ready` ngay tại LB như mẫu trên.

## 7. Sau khi lên

1. Đăng nhập `admin`, đổi mật khẩu (Cài đặt → Hồ sơ).
2. Cài đặt → Cấu hình hệ thống → **Telegram**: nhập bot token, thêm nhóm (Chat ID),
   **Lưu**, rồi bấm **Kiểm tra** từng nhóm (gửi một tin thật; nhóm chưa kiểm tra
   không nhận gì). Ở Phân luồng thông báo, bật các loại tin cho từng nhóm.
3. Kết nối → thêm nguồn → **Test**. Test thành công sẽ quét danh mục nguồn một lần.
4. Pipeline → Tạo pipeline. Chạy thử, xem tab Lượt chạy và kiểm dữ liệu trong SQL Workspace.
5. Bật **Đối soát** ở tab Đối soát của pipeline nếu cần so số dòng hằng ngày.
6. Cài bản tin hằng ngày: [deploy/digest/README.md](../deploy/digest/README.md).
7. Kiểm thư mục sao lưu `METADATA_BACKUP_HOST_DIR` có tệp sau 01:40 đêm đầu tiên.
8. Chạy thử theo [KICH_BAN_DEMO.md](KICH_BAN_DEMO.md) (mỗi loại nguồn có kết quả mong
   đợi). Hướng dẫn thao tác chi tiết cho người dùng:
   [HUONG_DAN_SU_DUNG_ETL_HUB.docx](HUONG_DAN_SU_DUNG_ETL_HUB.docx).

## 8. Triển khai có HA (môi trường thật)

Các mục 1–7 dựng được trên một máy ứng dụng. Môi trường thật nên bỏ điểm lỗi đơn ở
mọi lớp. Đề xuất cho quy mô 1–20 TB (10–30 hệ thống nguồn, vài trăm triệu dòng/ngày):

| Thành phần | Số node | Mỗi node (vCPU · RAM · đĩa) | Cơ chế HA |
|---|---|---|---|
| Ứng dụng ETL Hub (+ HAProxy, Iceberg REST, Redis đặt chung) | 2 | 16 · 32 GB · 200 GB SSD | API, webserver, worker chạy cả 2 node; **Dagster daemon chỉ chạy 1 node** (Dagster không cho 2 daemon cùng lúc), node kia dự phòng |
| PostgreSQL (metadata, Dagster, DB của REST catalog) | 3 | 8 · 32 GB · 500 GB SSD | Patroni + etcd, tự chuyển primary; nên bật sao chép đồng bộ |
| SeaTunnel Zeta | 3 | 16 · 64 GB · 200 GB SSD | Cụm Hazelcast; mất 1 node vẫn chạy, bảng lỗi được thử lại tự động. `SEATUNNEL_HEAP` ≈ 32g |
| Object store S3 (MinIO phân tán, Ceph…) | 4 | 8 · 32 GB · 4 × 8 TB | Erasure coding EC:4 trên 16 ổ ≈ 96 TB dùng được, chịu mất 1 node |
| StarRocks FE | 3 | 8 · 32 GB · 200 GB SSD | 1 leader + 2 follower |
| StarRocks CN | 3 | 16 · 64 GB · 1 TB NVMe | NVMe làm cache dữ liệu Iceberg |
| **Tổng** | **18 VM** | ≈ 208 vCPU · 768 GB RAM | Mạng 10 GbE; 25 GbE giữa SeaTunnel, S3 và StarRocks |

Ghi chú:

- Ứng dụng kết nối mỗi dịch vụ qua **một địa chỉ**: đặt `DATABASE_URL*`, `DAGSTER_PG_URL`,
  `REDIS_URL`, `SEATUNNEL_API_URL`, `ICEBERG_REST_URI`, `S3_ENDPOINT`, `STARROCKS_URL`
  trỏ tới VIP/HAProxy, không trỏ vào một máy. Ứng dụng chưa hỗ trợ Redis Sentinel: dùng
  primary/replica + VIP (keepalived).
- Hai node ứng dụng chạy cùng một bản mã (cùng git revision, cùng `.env`, cùng
  `backend/keys/`). Chuyển Dagster daemon sang node dự phòng: dừng daemon ở node cũ
  (nếu còn sống) rồi khởi động ở node mới. Lượt đang chạy khi node chết mất tiến trình
  điều khiển; job SeaTunnel mồ côi bị bộ quét dừng, lượt lịch bị lỡ được chạy bù.
- Dung lượng S3: bảng nạp toàn bộ hằng ngày giữ snapshot 7 ngày, nên cần dung lượng dùng
  được ít nhất 2–3 lần kích thước lake.
- Dùng chung hạ tầng sẵn có (StarRocks, S3, PostgreSQL HA) thì bỏ các dòng tương ứng;
  tối thiểu còn 8 VM: 2 ứng dụng + 3 PostgreSQL + 3 SeaTunnel.
- Nền tảng dùng StarRocks làm engine nội bộ (kiểm đếm trước khi công bố, mốc nạp tăng
  dần, đối soát, SQL Workspace). Các engine khác (Trino, Spark, Flink…) đọc trực tiếp
  bảng Iceberg qua REST catalog, nhưng không được ghi vào các bảng do nền tảng quản lý.

