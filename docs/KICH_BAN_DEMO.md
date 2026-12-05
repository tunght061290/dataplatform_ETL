# Kịch bản demo & kiểm thử theo loại nguồn và chế độ nạp

Tài liệu dùng để (1) chạy thử trước buổi demo, (2) dẫn demo theo đúng thứ tự,
(3) biết trước kết quả đúng phải là gì. Mỗi kịch bản có: mục tiêu, các bước,
**kết quả mong đợi** và câu SQL để đối chiếu.

> Địa chỉ máy, tài khoản và tên pipeline dưới đây là chỗ giữ chỗ
> (`<oracle-host>`, `GOVDB`, `BSS_*`…). Bản có thông số lab thật để ở
> `docs/KICH_BAN_DEMO.local.md` trên máy chạy demo (khớp `*.local.md` trong
> `.gitignore`, không đưa lên git).

---

## 1. Nền tảng hỗ trợ gì

| Loại nguồn | Tạo kết nối | Nạp toàn bộ | Nạp tăng dần | Nguồn test trong lab |
|---|---|---|---|---|
| Oracle | ✅ | ✅ | ✅ | `GOVDB` — <oracle-host>:1521, service `<service-name>` (máy Windows/VMware phải bật) |
| PostgreSQL | ✅ | ✅ | ✅ | `banking` — <lab-db-host>:15432 |
| MySQL | ✅ | ✅ | ✅ | `cdc_test` — <lab-db-host>:13306 |
| SQL Server | ✅ | ✅ | ✅ | **Chưa có** máy SQL Server trong lab — không demo trực tiếp |
| Tệp (CSV/JSON/Parquet) | ✅ | ✅ | ❌ | Cần đặt tệp lên MinIO hoặc máy chạy SeaTunnel |
| REST API (GET, JSON) | ✅ | ✅ | ❌ | Cần một API mà máy chủ ETL gọi được |
| Snapshot qua SSH (kiểu HRM) | ✅ | theo snapshot | — | Cần máy chủ Windows OpenSSH có thư mục snapshot |

StarRocks, SingleStore, S3 (dạng kết nối riêng), MongoDB **không còn** trong
danh sách tạo kết nối — chưa có bộ quét danh mục/sinh job cho chúng.

> Đích dữ liệu luôn là lake Iceberg (`iceberg_catalog.raw`), truy vấn bằng
> StarRocks trong **SQL Workspace**. Tên bảng đích mặc định:
> `<TIỀN_TỐ>_<SCHEMA>_<BẢNG>` viết HOA (đổi được ở mục *Tên bảng đích*, bước *Lịch & tạo* của wizard).

---

## 2. Hiểu đúng các chế độ nạp (phải nói đúng khi demo)

| Chế độ (tên trên giao diện) | Đọc gì ở nguồn | Ghi gì ở đích | Dùng khi |
|---|---|---|---|
| **Nạp toàn bộ** | Cả bảng (trừ phần bị loại bởi *Điều kiện bổ sung*) | Ghi vào nhánh tạm của Iceberg, kiểm đủ số dòng rồi **thay toàn bộ** bảng đích; giữ tag để rollback | Bảng danh mục, bảng nhỏ/vừa, dữ liệu bị sửa/xóa tùy ý |
| **Nạp tăng dần** — *Lần đầu toàn bộ, sau đó chỉ giá trị mới (>)* | Lần 1: cả bảng. Từ lần 2: `cột_mốc > mốc lớn nhất đã nạp` | **Nối thêm** (append) | Dữ liệu chỉ thêm mới: giao dịch, log, sự kiện |
| **Nạp tăng dần** — *Từ một mốc trở đi (≥ ở lần đầu)* | Lần 1: `cột_mốc ≥ mốc nhập`. Từ lần 2: `> mốc đã lưu` | Nối thêm | Như trên nhưng không cần lịch sử cũ |
| **Nạp tăng dần** — *Theo ngày/kỳ của lần chạy*, **Số ngày lấy mỗi lần = 1** (vd T‑1) | Đúng ngày/tháng đó | **Xóa đúng lát đó ở đích rồi nạp lại** — chạy lại bao nhiêu lần cũng không trùng | Nguồn chốt số theo ngày/kỳ |
| **Nạp tăng dần** — *Theo ngày/kỳ của lần chạy*, **Số ngày lấy mỗi lần = N** (cửa sổ, vd T‑0 và 7 ngày) | Cả cửa sổ N ngày | Xóa cả cửa sổ ở đích rồi nạp lại | Nguồn còn sửa dữ liệu của vài ngày trước |
| **Nạp tăng dần** — *Một ngày/kỳ cố định (=)* | Đúng một giá trị | Xóa giá trị đó ở đích rồi nạp lại | Nạp lại một kỳ cụ thể |

**Điểm phải lưu ý (dễ bị hỏi):**

- Kiểu *"> mốc đã lưu"* **không gộp bản ghi cập nhật**: nếu cột mốc là
  `updated_at` và một dòng cũ bị sửa, dòng đó sẽ được nối thêm lần nữa (trùng
  khóa). Với dữ liệu bị sửa → dùng *Theo ngày/kỳ của lần chạy* với nhiều ngày, hoặc *Nạp toàn bộ*.
- Lát/cửa sổ theo ngày đầu tiên không có dòng nào (vd hôm qua nguồn trống) là **thành công với 0 dòng** — lần sau đọc lại lát đó.
- Cột PostgreSQL `timestamp with time zone` được lưu ở lake theo **giờ UTC** (kiểu DATETIME); ranh giới ngày của lát/cửa sổ cũng tính theo UTC.
- StarRocks cache metadata Iceberg: ngay sau khi lượt chạy xong, `COUNT(*)` có thể còn số cũ **khoảng 10–60 giây**. Chờ một chút rồi chạy lại câu SQL.
- Nếu bảng đích đã có dữ liệu nhưng chưa có mốc (vd nạp bởi công cụ khác), lần
  chạy tăng dần đầu tiên tự lấy `MAX(cột_mốc)` ở đích làm mốc — không nạp lại cả bảng.
- Nguồn tệp và REST API chỉ có *Nạp toàn bộ*.
- Lỗi giữa chừng ở chế độ toàn bộ **không làm hỏng bảng đích** (bảng đích chỉ
  được thay khi lượt nạp đủ số dòng).

---

## 3. Chuẩn bị trước giờ demo (làm trước ít nhất 1 giờ)

- [ ] Máy Windows/VMware chứa Oracle GOVDB đang bật; từ máy ETL: `nc -zv <oracle-host> 1521`.
- [ ] `docker compose ps` — mọi container `healthy`; trang **Tổng quan** khung "Nền tảng" báo *"Cả … dịch vụ hoạt động bình thường"*.
- [ ] Trang **Kết nối**: bấm ⚡ ở từng kết nối demo → *Thành công*.
- [ ] Trong wizard pipeline, bước 1 chọn từng nguồn → khung *Catalog nguồn* đã có bảng (nếu chưa: bấm quét lại, chờ xong).
- [ ] Xóa pipeline/bảng của lần tập dượt trước để danh sách sạch (hoặc đặt tên mới có hậu tố `_DEMO2`).
- [ ] Mở sẵn tab **SQL Workspace** để đối chiếu số dòng.
- [ ] Không chọn các bảng ≥ 1 triệu dòng để chạy trực tiếp (transactions, card_txns 3 triệu dòng) — dùng bảng nhỏ hoặc đặt *Mốc bắt đầu* gần đây.
- [ ] Đã có sẵn kết nối và pipeline mẫu từ lần kiểm thử 30/11/2026: `QA PostgreSQL banking`, `QA MySQL thẻ` và các pipeline `QA_*` (xem mục 7) — dùng được ngay để demo hoặc xóa đi trước buổi demo.

---

## 4. Kịch bản theo loại nguồn

### A. Oracle — GOVDB (BSS)

Chỉ đọc, **không ghi** vào nguồn Oracle này. Có 18 bảng `BSS_*` có dữ liệu
(1.000–3.000 dòng/bảng); các bảng còn lại rỗng.

**A1. Tạo kết nối** (hoặc dùng kết nối `GOVDB Oracle` có sẵn)
1. Kết nối → *Tạo kết nối* → chọn **Oracle**.
2. Địa chỉ `<oracle-host>`, cổng `1521`, Service name `<service-name>`, tài khoản `GOVDB`.
3. *Tùy chọn nâng cao* → *Chỉ quét các schema*: `GOVDB` (nguồn có ~3.800 bảng — giới hạn để quét nhanh).
4. Bấm **Kiểm tra kết nối** → dải xanh *"Kết nối thông — oracle 19…"*. Bấm **Lưu và kiểm tra**.

Kết quả mong đợi: kết nối xuất hiện trong danh sách, trạng thái *Thành công*.
Thử sai: đổi service name thành `abc` → dải đỏ nêu rõ lỗi, không lưu nhầm.

**A2. Nạp toàn bộ** — dùng pipeline có sẵn `BSS_GHTT` (3 bảng)
1. Pipeline → `BSS_GHTT` → **Chạy ngay**.
2. Theo dõi tab *Lịch sử chạy*: trạng thái Đang chạy → Thành công (≈15–30 giây).
3. SQL Workspace:
   ```sql
   SELECT COUNT(*) FROM iceberg_catalog.raw.BSS_CSS_GHTT_OB;
   SELECT COUNT(*) FROM iceberg_catalog.raw.BSS_CSS_GHTT_CHUYENDOI;
   ```
Kết quả mong đợi: số dòng đích = số dòng nguồn (cột *Đọc/Ghi* của từng bảng
trong lượt chạy bằng nhau). Chạy lại lần 2 → số dòng **không tăng** (thay toàn bộ).

**A3. Nạp tăng dần theo `NGAY_CN`** — tạo mới
1. Pipeline mới → nguồn `GOVDB Oracle` → chọn bảng `BSS_CSS_HD_THUEBAO`.
2. Bước Đồng bộ: **Nạp tăng dần**, cột mốc `NGAY_CN`, cách lấy *Lần đầu toàn bộ, sau đó chỉ giá trị mới (>)*.
3. Bước *Lịch & tạo*: mục *Tên bảng đích* đặt `BSS_CSS_HD_THUEBAO_INC` (tránh trùng bảng của pipeline toàn bộ), lịch *Thủ công*. Tạo.
4. **Chạy ngay** lần 1 → ghi đủ số dòng của bảng.
5. **Chạy ngay** lần 2 → *0 dòng mới*, lượt chạy vẫn Thành công.

Kết quả mong đợi: `COUNT(*)` ở đích sau lần 2 = sau lần 1 (không trùng).
Vì không được ghi vào Oracle, phần "có dữ liệu mới" demo bằng PostgreSQL (B3).

### B. PostgreSQL — `banking`

Kết nối: địa chỉ `<lab-db-host>`, cổng `15432`, database `banking`, tài
khoản chỉ-đọc `etl_reader` (tạo ngày 30/11/2026, chỉ có quyền SELECT), tiền
tố bảng đích `banking` (bản QA dùng `qa_bank`). *Tùy chọn nâng cao → Chỉ quét
các schema*: `public`.

**B1. Nạp toàn bộ — nhiều bảng một pipeline**
1. Pipeline mới → nguồn PostgreSQL → chọn `public.loans` (180k), `public.products`, `public.branches`.
2. **Nạp toàn bộ**, lịch *Hằng ngày 01:00*. Tạo → **Chạy ngay**.
3. Đối chiếu:
   ```sql
   SELECT COUNT(*) FROM iceberg_catalog.raw.BANKING_PUBLIC_LOANS;   -- = 180000
   ```
Kết quả mong đợi: 3 bảng Thành công, mỗi bảng một dòng trong chi tiết lượt chạy.

**B2. Nạp toàn bộ có điều kiện**
- Như B1 với `public.customers`, *Điều kiện bổ sung* `segment = 'VIP'`.
- Mong đợi: số dòng đích = `SELECT COUNT(*) FROM customers WHERE segment='VIP'` ở nguồn.

**B3. Nạp tăng dần có dữ liệu mới** (`public.transactions`, 3 triệu dòng)
1. Chọn `public.transactions` → **Nạp tăng dần**, cột mốc `txn_date`,
   cách lấy *Từ một mốc trở đi*, mốc `2026-05-25` (chỉ vài nghìn dòng cuối — chạy nhanh).
2. Chạy lần 1 → ghi N dòng (`txn_date ≥ 2026-05-25`).
3. Thêm 3 giao dịch mới ở nguồn (chỉ làm trên DB test):
   ```sql
   INSERT INTO transactions (txn_id, account_id, txn_date, txn_type, channel, amount, currency, balance_after, counterparty, status)
   SELECT max_id + g, (SELECT account_id FROM accounts LIMIT 1), now(), 'DEPOSIT', 'MOBILE', 100000, 'VND', 0, 'DEMO', 'POSTED'
   FROM (SELECT MAX(txn_id) max_id FROM transactions) m, generate_series(1,3) g;
   ```
4. Chạy lần 2 → **đúng 3 dòng mới**.
   ```sql
   SELECT COUNT(*) FROM iceberg_catalog.raw.BANKING_PUBLIC_TRANSACTIONS;  -- = N + 3
   ```

**B4. Cửa sổ 7 ngày — dữ liệu bị sửa** (`public.customers`, cột `updated_at`)
1. **Nạp tăng dần**, cột mốc `updated_at`, cách lấy *Theo ngày/kỳ của lần chạy*,
   *Ngày mới nhất cần lấy* = T‑0, *Số ngày lấy mỗi lần* = 7. Lần 1 thường là 0 dòng (dữ liệu mẫu cũ) — vẫn Thành công.
2. Chạy lần 1. Sửa 1 khách hàng ở nguồn: `UPDATE customers SET segment='VIP', updated_at=now() WHERE customer_id=1;`
3. Chạy lần 2 → khách hàng 1 ở đích có `segment='VIP'` và **chỉ 1 dòng**:
   ```sql
   SELECT customer_id, segment, COUNT(*) FROM iceberg_catalog.raw.BANKING_PUBLIC_CUSTOMERS WHERE customer_id = 1 GROUP BY 1,2;
   ```
Ý cần nói: kiểu "> mốc" sẽ tạo 2 dòng cho khách hàng này; kiểu cửa sổ xóa
và nạp lại cả cửa sổ nên không trùng.

### C. MySQL — `cdc_test`

Kết nối: `<lab-db-host>`, cổng `13306`, database `cdc_test`, tài khoản
chỉ-đọc `etl_reader`, tiền tố `cards` (bản QA dùng `qa_card`).

**C1. Nạp toàn bộ** — `merchants` (8.000), `merchant_categories` (300), `card_products` (18).
Mong đợi: `SELECT COUNT(*) FROM iceberg_catalog.raw.CARDS_CDC_TEST_MERCHANTS` = 8000.
(Số dòng ước lượng hiển thị trong wizard của MySQL là ước tính, có thể lệch.)
⚠️ Cột `city` của bảng mẫu này **đã bị lỗi mã hóa ngay từ nguồn** ("Ä\x90Ã\xa0 Náºµng") —
đừng dùng để khoe tiếng Việt; dùng PostgreSQL `branches.branch_name` ("Chi nhánh Ba Đình") thay thế.

**C2. Nạp tăng dần** — `chargebacks` (≈60k), cột mốc `opened_at`, *Lần đầu toàn bộ, sau đó chỉ giá trị mới*.
1. Chạy lần 1 → ≈60k dòng.
2. Thêm 2 dòng: `INSERT INTO chargebacks SELECT MAX(cb_id)+1, 1, 'R01', 50000, 'OPEN', NOW() FROM chargebacks;` (chạy 2 lần).
3. Chạy lần 2 → đúng 2 dòng mới.

**C3. Theo ngày của lần chạy** — `card_txns`, cột mốc `txn_ts`, *Theo ngày/kỳ của lần chạy*, T‑1, 1 ngày.
Mong đợi: chỉ dòng của ngày hôm qua; bấm **Chạy ngay** lần nữa → số dòng ở đích **không đổi** (xóa lát rồi nạp lại).
(Nếu dữ liệu test không có ngày hôm qua → 0 dòng là đúng.)

### D. SQL Server (chưa có nguồn trong lab)

Khi có máy SQL Server: tạo kết nối (cổng 1433, bật TCP/IP, tài khoản SQL
Authentication thuộc `db_datareader`), rồi chạy lại B1 (toàn bộ) và B3 (tăng
dần theo cột `datetime2`). **Không đưa SQL Server vào demo trực tiếp** cho tới
khi đã chạy qua hai kịch bản này.

### E. Tệp CSV trên MinIO

1. Đưa tệp lên MinIO, vd `s3://landing/demo/khach_hang.csv` (UTF‑8, dòng đầu là tên cột).
2. Tạo kết nối **Tệp dữ liệu** → Nơi lưu *MinIO / S3*, đường dẫn trên, định dạng CSV → Kiểm tra.
3. Pipeline mới → nguồn tệp → *Dò schema tự động* → kiểm tra kiểu cột → Tạo → Chạy.
Mong đợi: số dòng đích = số dòng tệp trừ dòng tiêu đề. Chỉ có *Nạp toàn bộ*.

### F. REST API

Chỉ demo khi có API nội bộ (dải IP nằm trong `INTERNAL_DB_ALLOWED_CIDRS`) hoặc
API công khai mà máy chủ ETL ra Internet được. Cần biết JSONPath tới mảng bản
ghi và tổng số trang nếu phân trang. Chỉ có *Nạp toàn bộ*.

### G. Snapshot qua SSH

Chỉ demo khi máy chủ Windows OpenSSH (thư mục snapshot kiểu HRM) truy cập
được. Tạo kết nối cần SSH fingerprint (`ssh-keyscan -t ed25519 <máy chủ> | ssh-keygen -lf -`).
Pipeline tạo từ nút **Pipeline snapshot SSH** ở trang Pipeline (nút chỉ hiện khi đã có kết nối Snapshot SSH; không qua wizard thường).

---

## 5. Kịch bản lỗi & phục hồi (cho thấy hệ thống an toàn)

| # | Thao tác | Kết quả mong đợi |
|---|---|---|
| E1 | Tạo kết nối với mật khẩu sai → Kiểm tra | Dải đỏ "Chưa kết nối được" kèm lý do; không có kết nối rác |
| E2 | Bấm *Lưu và kiểm tra* khi bỏ trống ô bắt buộc | Ô lỗi viền đỏ, có chữ giải thích, form cuộn tới ô đầu tiên |
| E3 | Tắt Oracle (hoặc rút mạng) rồi chạy pipeline Oracle | Lượt chạy Lỗi với thông báo dễ hiểu; **bảng đích giữ nguyên dữ liệu cũ** (`COUNT(*)` không đổi) |
| E4 | Pipeline nhiều bảng có 1 bảng lỗi | Trạng thái *Thành công một phần*; nút **Chạy lại N bảng lỗi** chỉ chạy lại các bảng đó |
| E5 | Sửa cấu hình bảng của pipeline đang bật | Wizard tự tạm dừng → lưu → bật lại, có thông báo |
| E6 | Trang Tổng quan khi có lỗi | Dòng kết luận đỏ "N bảng đang lỗi, cần xử lý" + nút *Xem lỗi* |

---

## 6. Thứ tự demo gợi ý (≈20 phút)

1. **Tổng quan** (1') — đọc dòng kết luận, 4 con số, danh sách pipeline.
2. **Kết nối** (3') — A1: chọn Oracle → form tự hiện đúng thông tin cần nhập → Kiểm tra → Lưu. Mở thử PostgreSQL/Tệp để thấy form đổi theo loại.
3. **Nạp toàn bộ** (4') — B1 hoặc A2: tạo, chạy, đối chiếu số dòng trong SQL Workspace.
4. **Nạp tăng dần** (6') — B3: lần 1 → thêm 3 dòng → lần 2 đúng 3 dòng.
5. **Dữ liệu bị sửa** (3') — B4: giải thích vì sao dùng cửa sổ thay vì "> mốc".
6. **An toàn khi lỗi** (3') — E3 hoặc E4.

---

## 7. Biên bản chạy thử

Lần chạy thật 30/11/2026 (tài khoản `claude_qa`, kết nối và pipeline tạo qua giao diện):

| Kịch bản | Pipeline | Kết quả | Đối chiếu |
|---|---|---|---|
| A1 | — | ✅ Kiểm tra kết nối Oracle thành công (19.3.0.0) | |
| A2 | `BSS_GHTT` | ✅ 5.794 dòng | |
| A3 | `QA_ORACLE_INCREMENTAL` | ✅ lần 1: 3.000 dòng · lần 2: 0 dòng | không trùng |
| B1 | `QA_PG_FULLLOAD` | ✅ 180.285 dòng; chạy lại 2 lần | loans 180.000 = nguồn, không trùng |
| B3 | `QA_PG_INCREMENTAL` | ✅ lần 1: 9.263 dòng (≥ 2026‑05‑25) · thêm 3 dòng → lần 2: đúng 3 dòng | 9.266 = nguồn |
| B4 | `QA_PG_WINDOW` | ✅ sửa khách hàng 1 → chỉ 1 dòng, `segment = VIP` | không trùng |
| B4' | `QA_PG_WINDOW_EMPTY` | ✅ cửa sổ rỗng lần đầu = Thành công, 0 dòng | |
| C1 | `QA_MY_FULLLOAD` | ✅ 8.318 dòng | 8.000 / 300 / 18 = nguồn |
| C2 | `QA_MY_INCREMENTAL` | ✅ lần 1: 60.000 · thêm 2 dòng → lần 2: đúng 2 dòng | |
| E1 | — | ✅ mật khẩu sai báo rõ lý do, không lưu | |

Lỗi phát hiện và đã sửa trong lần chạy này: driver openGauss trong image
SeaTunnel chặn mọi nguồn PostgreSQL; cột `timestamptz` làm hỏng lượt nạp;
StarRocks chưa thấy nhánh tạm khi công bố; lát/cửa sổ rỗng lần đầu bị báo lỗi;
wizard bỏ qua tiền tố bảng đích của kết nối.

| Kịch bản | Ngày chạy | Người chạy | Kết quả | Ghi chú |
|---|---|---|---|---|
| | | | | |
