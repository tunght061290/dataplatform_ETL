# Kịch bản Demo & Hướng dẫn Thao tác Chi tiết — ETL Hub

Tài liệu dùng để (1) chuẩn bị và chạy thử trước buổi demo, (2) dẫn demo **từng bước click trên giao diện web** theo đúng mạch giá trị (bản **30 phút Lãnh đạo** hoặc **60 phút Kỹ thuật**), và (3) đối chiếu kết quả bằng số liệu thực đo và câu SQL trên StarRocks.

> Địa chỉ máy, tài khoản và tên nguồn dưới đây là chỗ giữ chỗ (`<oracle-host>`, `<lab-db-host>`, `GOVDB`, `BSS_*`…). Bản có thông số lab thật nằm ở `docs/KICH_BAN_DEMO.local.md` trên máy chạy demo (khớp `*.local.md` trong `.gitignore`, không đưa lên git).
>
> 👉 **Kiến trúc nền tảng, từ điển từng dịch vụ & Q&A kỹ thuật để trình chiếu kèm:** xem [KIEN_TRUC_NEN_TANG.md](KIEN_TRUC_NEN_TANG.md).

---

## 1. Nền tảng hỗ trợ gì

| Loại nguồn | Tạo kết nối | Nạp toàn bộ | Nạp tăng dần | Ghi chú demo |
|---|---|---|---|---|
| Oracle (11g–23ai) | ✅ | ✅ | ✅ | Tự đọc giới hạn `SESSIONS_PER_USER`, hỗ trợ bảng lớn qua ROWID/partition |
| PostgreSQL | ✅ | ✅ | ✅ | Tài khoản chỉ-đọc (`SELECT`), hỗ trợ chia luồng đọc song song |
| MySQL | ✅ | ✅ | ✅ | Tài khoản chỉ-đọc (`SELECT`), hỗ trợ chia luồng đọc song song |
| SQL Server | ✅ | ✅ | ✅ | Cổng 1433, tài khoản `db_datareader` (chỉ demo trực tiếp khi có máy SQL Server trong lab) |
| Tệp (CSV/JSON/Parquet) | ✅ | ✅ | ❌ | Đọc trực tiếp từ MinIO/S3 hoặc đường dẫn local, **dò schema tự động** |
| REST API (GET, JSON) | ✅ | ✅ | ❌ | Hỗ trợ JSONPath & phân trang số trang biết trước |
| Snapshot qua SSH (kiểu HRM) | ✅ | theo snapshot | — | Xác thực SSH fingerprint, nạp theo thư mục thời điểm |

> Đích dữ liệu là bảng **Apache Iceberg** (`iceberg_catalog.raw`) lưu Parquet trên S3/MinIO, truy vấn bằng **StarRocks** trong **SQL Workspace** (mọi query engine hỗ trợ Iceberg như Trino/Spark/Flink đều đọc chung). Tên bảng đích mặc định: `<TIỀN_TỐ>_<SCHEMA>_<BẢNG>` viết HOA.

---

## 2. Hiểu đúng các chế độ nạp (phải nói đúng khi demo)

| Chế độ (tên trên giao diện) | Đọc gì ở nguồn | Ghi gì ở đích | Dùng khi |
|---|---|---|---|
| **Toàn bộ** | Cả bảng (trừ phần bị loại bởi *Điều kiện bổ sung*) | Ghi vào nhánh tạm Iceberg (WAP), kiểm đủ số dòng rồi **thay toàn bộ** bảng đích; giữ tag rollback 7 ngày | Bảng danh mục, bảng vừa/lớn cần đồng bộ lại, dữ liệu bị sửa/xoá tuỳ ý |
| **Tăng dần** — *Lần đầu toàn bộ, sau đó chỉ giá trị mới (>)* | Lần 1: cả bảng. Từ lần 2: `cột_mốc > mốc lớn nhất đã nạp` | **Nối thêm** (append) | Giao dịch, log, sự kiện chỉ thêm mới |
| **Tăng dần** — *Từ một mốc trở đi (≥ ở lần đầu)* | Lần 1: `cột_mốc ≥ mốc nhập`. Từ lần 2: `> mốc đã lưu` | Nối thêm | Như trên nhưng không cần lịch sử quá cũ |
| **Tăng dần** — *Theo ngày/kỳ của lần chạy*, **1 ngày** (vd T‑1) | Đúng ngày/tháng đó | **Xoá đúng lát đó ở đích rồi nạp lại** — chạy lại bao nhiêu lần cũng không trùng | Nguồn chốt số theo ngày/kỳ |
| **Tăng dần** — *Theo ngày/kỳ của lần chạy*, **N ngày** (vd T‑0 và 7 ngày) | Cả cửa sổ N ngày | Xoá cả cửa sổ ở đích rồi nạp lại | Nguồn còn sửa dữ liệu của vài ngày trước |
| **Tăng dần** — *Một ngày/kỳ cố định (=)* | Đúng một giá trị | Xoá giá trị đó ở đích rồi nạp lại | Nạp lại một kỳ cụ thể |

**Điểm kỹ thuật cần nắm chắc:**
- Kiểu `> mốc` **không gộp bản ghi bị UPDATE**; dữ liệu hay sửa phải dùng *Cửa sổ ngày trượt* hoặc *Toàn bộ*.
- Lát/cửa sổ rỗng lần đầu là **Thành công (0 dòng)**.
- Cột PostgreSQL `timestamptz` lưu ở lake theo **UTC** (DATETIME); ranh giới lát ngày tính theo UTC.
- Bảng lớn muốn đọc song song trên PG/MySQL cần khai báo `partition_column` kèm `partition_lower_bound` / `partition_upper_bound` & `partition_splits` (vì MIN/MAX auto-discovery mặc định tắt để bảo vệ DB nguồn).
- Lỗi giữa chừng ở chế độ toàn bộ **không làm hỏng bảng đích** (nhánh chính Iceberg không bị động tới).

---

## 3. Chiến lược khối lượng dữ liệu 3 tầng cho buổi demo

| Tầng | Khối lượng | Thời gian chạy | Vai trò trong buổi demo |
|---|---|---|---|
| **Tầng 1 — Live tương tác nhanh** | 250 – 180.000 dòng | 10 – 25 giây | Tạo kết nối, Wizard 4 bước, Full-load đa bảng, Lọc `WHERE`, Incremental `>`, Cửa sổ 7 ngày, Tệp CSV UTF-8 |
| **Tầng 2 — Live Benchmark triệu dòng** | **1,2 – 3,0 triệu dòng** | **35 – 75 giây** | Chạy trực tiếp đọc song song **4 luồng** ngay trên 1 node lab (~35K–53K dòng/giây E2E), dẫn chứng sang số liệu production Slide 23 (**500.000 dòng/giây đỉnh · 724 triệu dòng/ngày · 63,2 tỷ dòng**) |
| **Tầng 3 — Lakehouse đã nạp sẵn** | **~8,8 – 15 triệu dòng** đa nguồn | Nạp sẵn trước demo | Trình diễn **StarRocks OLAP** trên Apache Iceberg: tổng hợp 3M dòng (~0,7s) và **JOIN liên nguồn PostgreSQL × MySQL 4,1M dòng (~1s)**, bảng Đối soát & `SYNC_FLAG` có sẵn số liệu đẹp |

---

## 4. Checklist chuẩn bị trước giờ demo (trước ít nhất 1 giờ)

- [ ] Ổ đĩa máy chủ còn trống **≥ 30%** (`df -h /`).
- [ ] `docker compose ps` — mọi container `healthy`; `curl -s http://127.0.0.1/ready` cả 5 kiểm tra `ok: true`.
- [ ] Máy nguồn Oracle đang bật (`nc -zv <oracle-host> 1521`).
- [ ] Trang **Kết nối**: cả 4 nguồn (Oracle, PostgreSQL, MySQL, MinIO CSV) đều sáng xanh (*Thành công*) và đã quét danh mục.
- [ ] Dữ liệu nguồn test PG/MySQL có dữ liệu tươi ngày `T-2`, `T-1`, `T-0` (tránh demo lát ngày ra 0 dòng).
- [ ] Các bảng Tầng 3 đã nạp sẵn vào `iceberg_catalog.raw`; Đối soát đã chạy có kết quả `MATCH`; **Saved Queries** (6 câu SQL mẫu) đã lưu sẵn trong SQL Workspace.
- [ ] Mở sẵn 3 tab trình duyệt: **Tab 1** (`Tổng quan`), **Tab 2** (`SQL Workspace → Lịch sử & Đã lưu → Đã lưu`), **Tab 3** ([KIEN_TRUC_NEN_TANG.md](KIEN_TRUC_NEN_TANG.md)).

---

## 5. Hướng dẫn Thao tác Chi tiết 11 Kịch bản Demo (`K1 → K11`)

- **Bản 30 phút (Lãnh đạo / Business):** `K1 → K2 → K3 → K4 → K5 → K7 → K10`
- **Bản 60 phút (Ban Kỹ thuật / POC):** Trọn bộ `K1 → K11`

### K1. Tổng quan & Sức khỏe Hệ thống (3 phút)
1. Menu trái → bấm **Tổng quan**: chỉ dòng kết luận trạng thái nền tảng, 4 thẻ KPI (lượt chạy 24h, tỷ lệ thành công, số dòng đã nạp) và bảng pipeline đang hoạt động.
2. Menu trái (*Quan sát*) → bấm **Giám sát** → bấm lần lượt 3 tab:
   - **Lượt chạy**: xem toàn bộ lượt chạy đa nguồn kèm thời gian & số dòng Đọc/Ghi.
   - **Xu hướng**: biểu đồ thành công/lỗi 7/30/90 ngày.
   - **Sức khỏe hệ thống**: trạng thái xanh của PostgreSQL, Redis, Dagster (7 daemon + 10 sensor), SeaTunnel Zeta, StarRocks (FE/CN), MinIO/S3, nhịp tim tiến trình & bộ nhớ cgroup/OOM-kill.

### K2. Khai báo Đa nguồn & Kiểm tra Thật (4 phút)
1. Menu trái (*Làm việc với dữ liệu*) → bấm **Kết nối**: chỉ 4 nguồn đang sáng xanh (*Thành công*) kèm độ trễ (`ms`).
2. Bấm biểu tượng **⚡ (Kiểm tra)** trên kết nối PostgreSQL → hiện thông báo xanh *"Kết nối thành công"*.
3. Bấm **Tạo kết nối** → chọn **PostgreSQL** → cố tình nhập sai mật khẩu → bấm **Kiểm tra** → hiện dải đỏ **Kết nối thất bại** nêu rõ lý do, không lưu kết nối rác.
4. Bấm đổi thử loại nguồn sang **Oracle** (thấy ô `Service Name` + cảnh báo giới hạn `SESSIONS_PER_USER`) và **Tệp dữ liệu** (thấy chọn `MinIO / S3`, định dạng CSV/JSON/Parquet) để khách thấy giao diện thích ứng theo loại nguồn.

### K3. Wizard 4 bước — Nạp Toàn bộ Đa bảng & Lọc `WHERE` (5 phút)
1. Menu trái → **Pipeline** → bấm **Pipeline mới**:
   - **Bước 1 (`Nguồn & đích`):** Chọn kết nối PostgreSQL (`banking`) → chỉ đích mặc định `iceberg_catalog.raw` & catalog đã quét → bấm **Tiếp theo**.
   - **Bước 2 (`Chọn bảng`):** Lọc schema `public`, tích chọn `loans` (180K), `branches` (250 — tiếng Việt chuẩn), `products` (35) → bấm **Tiếp theo**.
   - **Bước 3 (`Đồng bộ`):** Giữ chế độ **Toàn bộ**; chỉ thêm mục *Điều kiện bổ sung (`WHERE`)* (ví dụ `segment = 'PRIVATE'` lọc đúng 83.333/500.000 KH) → bấm **Tiếp theo**.
   - **Bước 4 (`Lịch & tạo`):** Đặt tên pipeline, chọn lịch *Hằng ngày 01:00* để xem trước 5 lần chạy kế tiếp theo giờ VN → bấm **Triển khai**.
2. Bấm **Chạy ngay** → xác nhận **Nạp toàn bộ** → chuyển tab **Lịch sử chạy** xem từng bảng chạy độc lập và báo **Thành công** (~15–25s).
3. Đối chiếu trong **SQL Workspace**: `COUNT(*)` khớp 100%, tên chi nhánh tiếng Việt chuẩn (*"Chi nhánh Ba Đình 1"*); chạy lại lần 2 số dòng **không tăng**.

### K4. Nạp Tăng dần (`> mốc`) & Cửa sổ trượt 7 ngày Chống trùng khi `UPDATE` (7 phút)
- **Phần 4A — Thêm giao dịch mới (`transactions`, 3M dòng, mốc từ ngày `T-2`):**
  1. Mở pipeline tăng dần theo `txn_date` → tab **Lịch sử chạy** cho thấy lần 1 nạp `9.000` dòng gần nhất (không đọc lại 3M dòng cũ).
  2. Chèn live 3 giao dịch mới ở DB test nguồn:
     ```sql
     INSERT INTO transactions (txn_id, account_id, txn_date, txn_type, channel, amount, currency, balance_after, counterparty, status)
     SELECT max_id + g, (SELECT account_id FROM accounts LIMIT 1), now(), 'DEPOSIT', 'MOBILE', 2500000, 'VND', 0, 'DEMO_LIVE', 'POSTED'
     FROM (SELECT MAX(txn_id) max_id FROM transactions) m, generate_series(1,3) g;
     ```
  3. Bấm **Chạy ngay** → tab **Lịch sử chạy** hiện **đúng `3 / 3` dòng mới**.
- **Phần 4B — Dữ liệu bị sửa (`UPDATE`) dùng Cửa sổ trượt 7 ngày (`customers`, cột `updated_at`):**
  1. Mở pipeline cửa sổ 7 ngày (`{{ run_date_offset(days=-6) }}..{{ run_date }}`).
  2. Sửa `customer_id = 1` ở DB test nguồn:
     ```sql
     UPDATE customers SET segment = 'PRIVATE', updated_at = now() WHERE customer_id = 1;
     ```
  3. Bấm **Chạy ngay** → kiểm tra SQL Workspace: `customer_id = 1` cập nhật `PRIVATE` và **`COUNT(*) = 1`** (tuyệt đối không trùng 2 dòng).

### K5. Live Benchmark Triệu dòng Song song & Bảo vệ DB Nguồn (5 phút)
1. Mở pipeline triệu dòng đã cấu hình chia 4 luồng (`DEMO_PG_LOAN_PAYMENTS_1M` — 1,2M dòng, ~35s; hoặc `DEMO_MYSQL_CARD_TXNS_3M` — 3,0M dòng, ~57s).
2. Ở tab **Tổng quan → Cấu hình**: chỉ `Parallelism 4` và cột phân vùng (`payment_id`/`txn_id`), giải thích cơ chế trần luồng đọc bảo vệ DB nguồn.
3. Bấm **Chạy ngay** → theo dõi tab **Lịch sử chạy** hoàn tất 1,2M dòng trong ~35 giây (~34K–53K dòng/giây E2E ngay trên 1 node lab) → liên kết sang số liệu production Slide 23 (**500.000 dòng/giây đỉnh · 724 triệu dòng/ngày · 63,2 tỷ dòng**).

### K6. Đa nguồn: Oracle 19c, MySQL & Tệp CSV trên MinIO (4 phút)
- **Oracle:** Mở pipeline `DEMO_ORACLE_STAFF_AND_INC` → tab **Lịch sử chạy** (109.786 dòng trong 15 giây); bấm **Chạy ngay** lần 2 → bảng tăng dần `NGAY_CN` đọc **0 dòng mới**, không trùng.
- **MySQL:** Mở `DEMO_MYSQL_CARD_TXNS_DAILY_T1` (lát ngày T‑1, 3.000 dòng trong 14s, chạy lại không trùng) và `DEMO_MYSQL_CHARGEBACKS_INC` (60K tăng dần theo `opened_at`).
  > ⚠️ Cột `merchants.city` của dữ liệu test MySQL bị lỗi encoding sẵn ở nguồn — dùng PostgreSQL `branches.branch_name` và MinIO CSV để trình diễn tiếng Việt UTF-8.
- **Tệp CSV trên MinIO (`s3://landing/demo/chi_nhanh_kpi.csv`, 10.000 dòng):** trong Wizard bước 2 bấm **Dò schema tự động**, nạp toàn bộ và truy vấn tiếng Việt chuẩn trên StarRocks.

### K7. An toàn khi Lỗi: Công bố Nguyên tử (WAP) & Thành công Một phần (5 phút)
| # | Thao tác | Kết quả mong đợi |
|---|---|---|
| E1 | Tạo kết nối sai mật khẩu → **Kiểm tra** | Dải đỏ nêu rõ lỗi, không lưu rác |
| E2 | Mất kết nối / lỗi điều kiện khi nạp toàn bộ | Lượt chạy báo **Lỗi** dễ hiểu; **bảng đích trên StarRocks giữ nguyên 100% dữ liệu cũ** (`COUNT(*)` không đổi) |
| E3 | Pipeline nhiều bảng có 1 bảng lỗi | Trạng thái **Thành công một phần**; bảng đúng vẫn công bố; bấm **Chạy lại N bảng lỗi** chỉ chạy lại đúng bảng lỗi |
| E4 | Bỏ lỡ lịch do bảo trì/restart | `batch_freshness_reconciler` tự chạy bù lượt bị lỡ |

### K8. Đối soát Tự động, Cờ Đồng bộ (`SYNC_FLAG`) & Cổng Sẵn sàng Nguồn (5 phút)
1. Mở pipeline đã bật đối soát (`DEMO_PG_CORE_FULL` / `DEMO_PG_TXN_3M_BENCH`) → bấm tab **Đối soát** → xem lịch sử `MATCH` (`diff = 0`) → bấm **Đối soát ngay** để chạy đối chiếu trực tiếp (~0,2–2,7s kể cả bảng 3 triệu dòng).
2. Mở **SQL Workspace** chạy truy vấn `default_catalog.mart.sync_flag` (`STATUS = 'SUCCESS'`, `COUNT_MATCH = 1`) — giải thích cách hệ thống BI/DWH hạ nguồn đọc cờ để chạy báo cáo đúng thời điểm; trình bày thêm cổng sẵn sàng nguồn (`dwh.etl_eod_flag`).

### K9. Nạp lại Dữ liệu theo Dải (Backfill) & Phát hiện Schema Drift (5 phút — Bản 60')
1. **Nạp lại dữ liệu:** Mở pipeline tăng dần → bấm tab **Nạp lại dữ liệu** → chỉ khung **Ngày / tháng còn thiếu** (nút **Kiểm tra**) và khung **Nạp lại một khoảng** (nhập **Từ ngày → Đến ngày**, bấm **Xem kế hoạch**, chỉ cài đặt tránh giờ cao điểm & nhường lịch trên cùng nguồn).
2. **Schema Drift:** Thêm 1 cột mới trên bảng thử nghiệm `demo_schema_drift` ở PG → chạy kiểm tra / quét lại catalog → xem cảnh báo **Thay đổi cấu trúc cột nguồn** để DE duyệt chủ động.

### K10. SQL Workspace trên StarRocks — Khai thác OLAP Đa nguồn Dưới 1 Giây (4 phút)
1. Mở **SQL Workspace** → bấm **Lịch sử & Đã lưu** → tab **Đã lưu** (thư mục *Demo Playbook*):
   - Chạy câu tổng hợp **3 triệu dòng giao dịch Banking theo tháng & kênh** (~0,67s).
   - Chạy câu **JOIN liên nguồn Core Banking (PG 500K KH) × Hệ thống Thẻ (MySQL 600K thẻ × 3M giao dịch)** (~0,98s):
     ```sql
     SELECT
         c.segment AS phan_khuc_khach_hang,
         COUNT(DISTINCT c.customer_id) AS so_khach_hang,
         COUNT(t.txn_id) AS so_giao_dich_the,
         ROUND(SUM(t.amount) / 1e9, 2) AS tong_chi_tieu_ty_vnd
     FROM iceberg_catalog.raw.BANK_PUBLIC_CUSTOMERS c
     JOIN iceberg_catalog.raw.CARD_CDC_TEST_CARDS cd ON cd.holder_customer_code = c.customer_code
     JOIN iceberg_catalog.raw.CARD_CDC_TEST_CARD_TXNS t ON t.card_id = cd.card_id
     GROUP BY 1
     ORDER BY 4 DESC;
     ```
2. Tại khung **Kết quả**: chuyển từ tab **Bảng** → tab **Biểu đồ** để vẽ đồ thị trực tiếp, bấm **Đo kế hoạch thực thi** (*Query Profile*) và chỉ nút **Xuất CSV / Excel**.

### K11. Quản trị, RBAC, Audit Log, Telegram & Gói Offline Air-Gap (3 phút)
1. Menu trái → **Cài đặt**:
   - **Người dùng** & **Vai trò & truy cập**: 5 vai trò chuẩn (`Admin`, `DE`, `DA`, `Business`, `Viewer`) + tạo vai trò tuỳ chỉnh, hỗ trợ LDAP/AD.
   - **Cấu hình hệ thống**: phân luồng cảnh báo Telegram theo nhóm chat; **Quét nguồn** (lịch quét catalog trực quan); **Bảng đã xóa** (khôi phục bảng Iceberg).
2. Menu trái → **Nhật ký** (và **Quản trị → Lịch sử truy cập**): kiểm toán đầy đủ mọi thao tác demo theo user/IP/thời gian, xuất CSV.
3. Nhắc gói phát hành offline air-gap (`dataplatform_ETL-v1.0.0-offline.tar.gz` + `.sha256`) và sao lưu metadata tự động lúc 01:40 hằng đêm.

---

## 6. Biên bản kiểm thử chuẩn (Lần chạy tổng kiểm chứng 06/12/2026)

| Hạng mục / Pipeline | Nguồn | Chế độ | Thời gian | Số dòng (Nguồn = StarRocks) | Đối soát / Ghi chú |
|---|---|---|---:|---:|---|
| Nạp tệp CSV UTF-8 | MinIO S3 CSV | Toàn bộ (10K) | 36s | 10.000 = 10.000 | Tiếng Việt UTF-8 chuẩn |
| Core Banking đa bảng (6 bảng) | PostgreSQL 16 | Toàn bộ | 66s | 680.848 = 680.848 | 6/6 bảng `MATCH` (diff=0) |
| Lọc điều kiện `WHERE` | PostgreSQL 16 | Toàn bộ có lọc | 38s | 83.333 = 83.333 | `segment = 'PRIVATE'` |
| Benchmark 1,2M dòng (4 luồng) | PostgreSQL 16 | Song song 4 luồng | **35s** | 1.200.000 = 1.200.000 | ~34.285 dòng/s E2E · `MATCH` (708ms) |
| Benchmark 3,0M dòng (4 luồng) | PostgreSQL 16 | Song song 4 luồng | **73s** | 3.009.003 = 3.009.003 | ~41.219 dòng/s E2E · `MATCH` (2,7s) |
| Tăng dần `> mốc` | PostgreSQL 16 | Tăng dần (`txn_date`) | 26s | 9.000 = 9.000 | Sẵn sàng bơm +3 dòng live |
| Cửa sổ trượt 7 ngày | PostgreSQL 16 | Cửa sổ `updated_at` | 19s | 200 = 200 | Sẵn sàng UPDATE chống trùng |
| Hệ thống Thẻ (4 bảng) | MySQL 8 | Toàn bộ | 50s | 608.318 = 608.318 | 4/4 bảng `MATCH` (diff=0) |
| Benchmark 3,0M dòng (4 luồng) | MySQL 8 | Song song 4 luồng | **57s** | 3.009.002 = 3.009.002 | ~52.789 dòng/s E2E · `MATCH` |
| Tăng dần tra soát | MySQL 8 | Tăng dần (`opened_at`) | 19s | 60.060 = 60.060 | Sẵn sàng bơm +2 dòng live |
| Lát ngày T‑1 | MySQL 8 | Lát ngày `txn_ts` | 14s | 3.000 = 3.000 | Idempotent 100% |
| Bảng lớn + Tăng dần | Oracle 19c | Toàn bộ + Tăng dần | **15s** | 109.786 = 109.786 | `MATCH` (399ms) |
| OLAP StarRocks 3M dòng | Iceberg/SR | `GROUP BY` 3M dòng | **0,67s** | 3.009.003 dòng | Trả kết quả tức thời |
| OLAP JOIN liên nguồn PG × MySQL | Iceberg/SR | JOIN 3 bảng (4,1M dòng) | **0,98s** | 500K × 600K × 3M | Dưới 1 giây |
