# Phương án Khảo sát, Chạy POC & Triển khai Chính thức — ETL Hub

> Tài liệu chuẩn hóa quy trình từ **Sau Demo Đạt → Khảo sát Hiện trường → Chạy POC có Tiêu chí Nghiệm thu → Triển khai Production Sau Trúng Thầu (Go-Live & Chuyển giao)**.
> Dùng để gửi kèm đề xuất kỹ thuật, làm việc với Ban CNTT / Hạ tầng / DBA / An toàn thông tin của khách hàng, và quản trị tiến độ dự án.
>
> Xem thêm: [Kiến trúc Nền tảng](KIEN_TRUC_NEN_TANG.md) · [Hướng dẫn Triển khai](DEPLOY.md) · [Vận hành](OPERATIONS.md) · [Kịch bản Demo](KICH_BAN_DEMO.md)

---

## Tổng quan Lộ trình Triển khai Dự án (4 Giai đoạn & Cổng Nghiệm thu)

```mermaid
flowchart LR
    G0["Sau Demo Đạt<br/>(Chốt phạm vi)"] --> G1["GĐ 1: Khảo sát Hiện trường<br/>(3–5 ngày)<br/>Exit: Chốt Phiếu khảo sát & Port"]
    G1 --> G2["GĐ 2: Chạy POC Thực tế<br/>(2–3 tuần)<br/>Exit: Ký Biên bản Nghiệm thu POC"]
    G2 --> G3["GĐ 3: Triển khai Production HA<br/>(6–8 tuần)<br/>Exit: Failover Drill + Parallel Run"]
    G3 --> G4["GĐ 4: Đào tạo, Go-Live & Chuyển giao<br/>(1–2 tuần)<br/>Exit: Nghiệm thu & Bảo hành SLA"]
```

---

## PHẦN A — BỘ PHIẾU KHẢO SÁT HIỆN TRƯỜNG (SITE SURVEY)

> Gửi biểu mẫu này cho đầu mối kỹ thuật của khách hàng ngay sau buổi demo đạt để chốt kiến trúc, định cỡ phần cứng (sizing) và lập dự toán/kế hoạch cài đặt chính xác.

### A1. Khảo sát Danh mục Hệ thống Nguồn (Source Systems Inventory)

| # | Tên hệ thống nghiệp vụ | Loại CSDL & Phiên bản | Primary hay Standby/Replica? | Charset / Collation | Số bảng cần nạp | Bảng lớn nhất (dòng / GB) | Tần suất & SLA giờ chốt | Có bảng cờ EOD? | Trần phiên (`SESSIONS_PER_USER`) |
|---|---|---|---|---|---:|---|---|---|---|
| 1 | *VD: Core Banking / Billing* | *Oracle 19c* | *Standby (ưu tiên)* | *AL32UTF8 / VN8VN3* | *45* | *120M dòng / 80 GB* | *T-1 trước 06:00* | *Có (`EOD_FLAG`)* | *10* |
| 2 | *VD: CRM / Thẻ* | *PostgreSQL 16 / MySQL 8* | *Read Replica* | *UTF8* | *20* | *30M dòng / 25 GB* | *Mỗi giờ* | *Không* | *Unlimited* |
| 3 | *VD: ERP / Kế toán* | *SQL Server 2019* | *AG Read-Only* | *SQL_Latin1...* | *15* | *10M dòng / 8 GB* | *T-1 02:00* | *Không* | *—* |
| 4 | *VD: HRM / Đối tác* | *SSH Snapshot / CSV / API* | *—* | *UTF-8* | *10 tệp* | *2M dòng / 500 MB* | *Hằng ngày 05:00* | *Theo thư mục* | *—* |

**Câu hỏi bắt buộc hỏi DBA của khách hàng:**
1. Tài khoản cấp cho ETL Hub có quyền **chỉ-đọc (`SELECT`)** riêng biệt không? Có đọc được từ **Standby / Read Replica** để không chạm vào Primary không?
2. Có bảng nào nguồn chỉ giữ lịch sử ngắn ngày (ví dụ 7–30 ngày rồi purge) không? *(Quan trọng: bảng loại này bắt buộc dùng chế độ Tăng dần / Lát ngày, tuyệt đối không nạp lại toàn bộ kẻo mất lịch sử trong Lake).*
3. Có cửa sổ bảo trì/backup hằng đêm trên DB nguồn không (khung giờ nào hay bị kill session `ORA-00028`) để né lịch chạy?
4. Có bảng Oracle lớn ≥ 5 triệu dòng không có khóa số tăng dần/partition không? *(Để cấu hình tự chia theo `ROWID` hoặc partition).*
5. Có bảng nào dữ liệu của 3–7 ngày gần nhất còn bị `UPDATE` hồi tố không? *(Để cấu hình chế độ Cửa sổ trượt N ngày thay vì append `> mốc`).*

---

### A2. Khảo sát Hạ tầng Sẵn có & Phương án Tận dụng (Sizing Decision)

Đánh dấu các thành phần khách hàng **đã có sẵn** để chọn phương án cấp VM tối ưu nhất (chi tiết cấu hình từng node xem [DEPLOY.md mục 8](DEPLOY.md) & [KIEN_TRUC_NEN_TANG.md mục 5](KIEN_TRUC_NEN_TANG.md)):

| Thành phần hạ tầng | Trạng thái tại khách hàng | Phiên bản / Ghi chú |
|---|---|---|
| Object Storage S3 (MinIO / Ceph / SeaweedFS / S3 khác) | `[ ] Có sẵn` · `[ ] Dựng mới` | Dung lượng khả dụng cần ≥ **2,5–3× kích thước Lake** (do giữ snapshot 7 ngày) |
| StarRocks (3.3+ trở lên, FE + CN/BE) | `[ ] Có sẵn` · `[ ] Dựng mới` | Cần tạo `iceberg_catalog` và tài khoản `etl_app` (`SELECT`, `REFRESH`, `ALL` trên DB cờ) |
| Iceberg REST Catalog (Lakekeeper / Polaris / Gravitino) | `[ ] Có sẵn` · `[ ] Dựng mới` | Nếu chưa có, cài Lakekeeper nhẹ đi kèm App node |
| PostgreSQL HA (Patroni / Enterprise PG 15+) | `[ ] Có sẵn` · `[ ] Dựng mới` | Dùng lưu metadata ETL Hub + Dagster (~50–100 GB) |
| Công cụ BI / Khai thác hạ nguồn | `[ ] PowerBI` · `[ ] Tableau` · `[ ] Superset` · `[ ] Trino/Spark` · `[ ] Khác` | Có cần đọc bảng cờ `mart.sync_flag` hay tích hợp API? |

**Bảng chọn nhanh quy mô máy chủ cần cấp (Production HA 1–20 TB):**
- **Phương án 1 — Dựng mới toàn bộ (chưa có Lakehouse):** **17–18 VM** (~192–208 vCPU · 704–768 GB RAM).
- **Phương án 2 — Đã có sẵn S3 + StarRocks 3.3+:** chỉ cần **8 VM** (2 App + 3 PostgreSQL + 3 SeaTunnel).
- **Phương án 3 — Đã có sẵn S3 + StarRocks + PostgreSQL HA:** chỉ cần **5 VM** (2 App + 3 SeaTunnel).
- **Môi trường POC tối thiểu (2–3 tuần):** chỉ cần **2–3 VM** (xem mục B1).

---

### A3. Khảo sát Mạng, Tường lửa, Bảo mật & Tuân thủ

| Hạng mục | Thông tin cần chốt với đội Mạng / ATTT khách hàng |
|---|---|
| **Kết nối Internet** | `[ ] Air-Gap 100% (không Internet — dùng gói offline .tar.gz + .sha256)` · `[ ] Có Proxy nội bộ` · `[ ] Có Internet` |
| **Hệ điều hành & Container** | Linux (Ubuntu 22.04/24.04, RHEL/Rocky 8/9), Docker Engine 24+ & Compose v2; có cho phép gắn Docker socket cho `autoheal` không? |
| **Tên miền & Chứng chỉ HTTPS** | Domain nội bộ (VD: `etl.corp.local`), TLS đặt ở **HAProxy/F5 Load Balancer** hay ngay tại **Nginx**? |
| **Xác thực người dùng** | `[ ] Tài khoản nội bộ` · `[ ] Tích hợp LDAP / Active Directory` (cần LDAP URI, Base DN, Bind account, nhóm role) |
| **Dải mạng nguồn cho phép** | Danh sách CIDR cho `INTERNAL_DB_ALLOWED_CIDRS` (chống SSRF) |
| **Cảnh báo vận hành** | `[ ] Telegram Bot (mở outbound 443 tới api.telegram.org)` · `[ ] Email SMTP nội bộ` · `[ ] Cả hai` |
| **Lưu trữ kiểm toán & Backup** | Thời gian giữ Audit Log (`365 ngày` mặc định prod); vị trí lưu bản backup `pg_dump` ngoại vi (NFS / NAS / Backup Server) |

**Ma trận mở Firewall chuẩn (gửi đội Mạng mở trước ngày cài đặt ≥ 5 ngày):**

| STT | Nguồn (Source) | Đích (Destination) | Cổng (TCP) | Mục đích | Trạng thái |
|---:|---|---|---|---|---|
| 1 | Người dùng / VPN | VIP / HAProxy ETL Hub | `80`, `443` | Truy cập Web UI + API | `[ ] Chưa mở` |
| 2 | Máy App ETL Hub | Cụm SeaTunnel Zeta | `5801` | Gửi job HOCON, theo dõi trạng thái | `[ ] Chưa mở` |
| 3 | SeaTunnel ↔ SeaTunnel | Các node SeaTunnel | `5801` | Giao tiếp cụm Hazelcast | `[ ] Chưa mở` |
| 4 | App + SeaTunnel | Iceberg REST Catalog | `8181` | Quản lý metadata, nhánh WAP, công bố | `[ ] Chưa mở` |
| 5 | App + SeaTunnel + StarRocks | Object Store S3 | `9000` (hoặc `443`) | Đọc/ghi tệp Parquet & metadata | `[ ] Chưa mở` |
| 6 | Máy App ETL Hub | StarRocks FE | `9030`, `8030` | Kiểm đếm WAP, đối soát, `SYNC_FLAG`, SQL Workspace | `[ ] Chưa mở` |
| 7 | App + SeaTunnel | Các CSDL nguồn | `1521` / `5432` / `3306` / `1433` / `22` | Quét danh mục, kiểm cờ, đọc dữ liệu nguồn | `[ ] Chưa mở` |
| 8 | Máy App ETL Hub | LDAP/AD · SMTP · Telegram | `389/636` · `25/587` · `443` | Xác thực doanh nghiệp & gửi cảnh báo (tuỳ chọn) | `[ ] Chưa mở` |

---

## PHẦN B — PHƯƠNG ÁN CHẠY POC (PROOF OF CONCEPT · 2–3 TUẦN)

Mục tiêu POC: **Chứng minh ngay trên dữ liệu thật và hạ tầng thật của khách hàng** trong thời gian ngắn (2–3 tuần), không yêu cầu khách đầu tư cụm HA lớn ngay từ đầu.

### B1. Hạ tầng Tối thiểu cho POC (2–3 VM, không cần HA)

| VM | Vai trò | Cấu hình đề xuất | Ghi chú |
|---|---|---|---|
| **VM 1 — App Stack** | Nginx, FastAPI, Arq Worker, Dagster, PostgreSQL, Redis | 8 vCPU · 32 GB RAM · 200 GB SSD | Cài bằng gói offline `dataplatform_ETL-v1.0.0-offline.tar.gz` |
| **VM 2 — SeaTunnel** | 1 node SeaTunnel Zeta (`SEATUNNEL_HEAP=24g`) | 16 vCPU · 32–48 GB RAM · 200 GB SSD | Đủ test tải song song 4–10 luồng, đạt 100K–500K dòng/giây |
| **VM 3 — Lakehouse** *(bỏ qua nếu khách có sẵn)* | StarRocks FE + CN + Lakekeeper + MinIO/SeaweedFS | 16 vCPU · 64 GB RAM · 500 GB–1 TB SSD | Dùng kiểm chứng Iceberg + truy vấn OLAP StarRocks |

### B2. Thiết kế Bộ dữ liệu POC (6–10 bảng đại diện mọi bài toán khó)

Không cần kéo hàng trăm bảng trong POC — chỉ chọn **6–10 bảng đại diện** phủ đủ 5 nhóm tình huống khó nhất của khách hàng:
1. **Nhóm Danh mục & Tiếng Việt/Charset cũ (2 bảng):** 1 bảng Oracle (đặc biệt bảng có charset `VN8VN3`/tiếng Việt) + 1 bảng PG/MySQL/SQL Server → kiểm chứng nạp toàn bộ & toàn vẹn tiếng Việt.
2. **Nhóm Bảng Giao dịch Khối lượng lớn (1–2 bảng, từ 5–50 triệu dòng):** kiểm chứng chia luồng đọc song song (khóa số / partition / `ROWID`), đo tốc độ thực tế và giám sát CPU/session trên DB nguồn.
3. **Nhóm Tăng dần & Dữ liệu hay Sửa (2 bảng):** 1 bảng chỉ thêm mới (`> mốc`) + 1 bảng bị sửa trong 7 ngày (Cửa sổ trượt 7 ngày) → kiểm chứng không trùng bản ghi.
4. **Nhóm Cổng Sẵn sàng & Cờ Hạ nguồn (1 luồng):** kết nối bảng cờ EOD nguồn (nếu có) và kiểm tra sinh cờ `mart.sync_flag` tự động.
5. **Nhóm Tệp / API / Snapshot SSH (1 nguồn, nếu khách có):** kiểm chứng dò schema tự động và nạp tệp phẳng vào cùng Lakehouse.

### B3. Lộ trình Thực hiện POC Chi tiết (15 ngày làm việc)

| Thời gian | Công việc chính | Đầu ra (Output) |
|---|---|---|
| **Tuần 1 (Ngày 1–5)**<br>*Cài đặt & Kết nối* | • Kiểm tra VM, mở firewall, nhận tài khoản chỉ-đọc các DB nguồn.<br>• Cài gói offline trên VM POC (chứng minh air-gap).<br>• Kết nối các nguồn, quét catalog, cấu hình Telegram/SMTP & LDAP (nếu có).<br>• Tạo 6–10 pipeline POC theo Wizard 4 bước. | Hệ thống POC xanh `/ready` 5/5; toàn bộ kết nối nguồn kiểm tra thành công; danh mục bảng đã quét. |
| **Tuần 2 (Ngày 6–10)**<br>*Chạy Tải, Chức năng & Sự cố* | • Chạy nạp lịch sử & benchmark bảng lớn 5–50 triệu dòng (đo dòng/giây & tải DB nguồn).<br>• Chạy lịch tự động T-1 liên tiếp 3–5 ngày + bật Đối soát tự động.<br>• Diễn tập tình huống lỗi: ngắt mạng giữa chừng (WAP giữ nguyên bảng đích), lỗi 1 bảng (chạy lại đúng bảng lỗi), nạp bù dải ngày (Backfill), thêm cột ở bảng test (Schema Drift). | Báo cáo đo hiệu năng & tải DB nguồn; bằng chứng ảnh/log toàn bộ kịch bản an toàn & phục hồi. |
| **Tuần 3 (Ngày 11–15)**<br>*Khai thác, Bảo mật & Nghiệm thu* | • Đội DA/BI khách hàng dùng SQL Workspace (& công cụ BI/Trino/Spark sẵn có) truy vấn trực tiếp bảng Iceberg.<br>• Kiểm tra phân quyền RBAC, Audit Log, Access History và thử sao lưu/khôi phục `restore_metadata.sh`.<br>• Tổng hợp báo cáo kết quả POC, đối chiếu tiêu chí và ký **Biên bản Nghiệm thu POC**. | **Báo cáo Kết quả POC** + **Biên bản Nghiệm thu POC** (làm cơ sở phê duyệt triển khai chính thức). |

### B4. Bộ 10 Tiêu chí Nghiệm thu POC (POC Acceptance Matrix)

| STT | Hạng mục kiểm chứng | Tiêu chí đạt (Pass Criteria) | Kết quả |
|---:|---|---|---|
| 1 | **Triển khai Offline (Air-Gap)** | Cài đặt thành công từ gói `.tar.gz` + `.sha256` không cần Internet; `/ready` 5/5 `ok: true` | `[ ] Đạt` |
| 2 | **Kết nối & Bảo vệ DB nguồn** | Chỉ dùng tài khoản `SELECT`; không vượt trần `SESSIONS_PER_USER`; CPU/IO nguồn trong ngưỡng DBA phê duyệt | `[ ] Đạt` |
| 3 | **Hiệu năng nạp bảng lớn** | Chia đọc song song ổn định; hoàn thành nạp bảng triệu/chục triệu dòng trong khung thời gian cam kết SLA | `[ ] Đạt` |
| 4 | **Độ chính xác & Đối soát** | 100% bảng POC có kết quả đối soát `MATCH` (`diff = 0`), bảo toàn dấu tiếng Việt & kiểu số `DECIMAL` | `[ ] Đạt` |
| 5 | **Tăng dần & Chống trùng** | Chạy lặp lát T-1 / cửa sổ trượt 7 ngày sau khi nguồn `UPDATE` không phát sinh bản ghi trùng | `[ ] Đạt` |
| 6 | **Công bố nguyên tử (WAP)** | Khi gây lỗi giữa chừng lượt nạp toàn bộ, bảng đích giữ nguyên 100% dữ liệu cũ; khôi phục được qua Tag Rollback | `[ ] Đạt` |
| 7 | **Vận hành: Backfill & Drift** | Nạp bù đúng dải 3 ngày không ảnh hưởng lịch sử cũ; phát hiện chính xác khi nguồn thêm/đổi cột | `[ ] Đạt` |
| 8 | **Khai thác mở & `SYNC_FLAG`** | Truy vấn OLAP trên StarRocks nhanh (dưới vài giây); sinh đủ cờ `mart.sync_flag` (`COUNT_MATCH=1`); engine ngoài đọc được bảng Iceberg (nếu test) | `[ ] Đạt` |
| 9 | **Bảo mật, RBAC & Audit** | Mật khẩu nguồn mã hóa AES-256-GCM; phân quyền đúng theo vai trò; ghi đủ Audit Log & xuất CSV được | `[ ] Đạt` |
| 10 | **Sao lưu & Khôi phục DR** | Chạy `pg_dump` tự động và phục hồi thành công sang DB trống bằng `restore_metadata.sh` | `[ ] Đạt` |

---

## PHẦN C — KẾ HOẠCH TRIỂN KHAI CHÍNH THỨC SAU TRÚNG THẦU (6–10 TUẦN)

Áp dụng khi đã ký hợp đồng / phê duyệt đầu tư để đưa hệ thống vào vận hành chính thức (Production HA).

### C1. Lộ trình 5 Giai đoạn (Timeline Chuẩn 8 Tuần)

| Giai đoạn | Thời gian | Nội dung thực hiện chi tiết | Cổng kiểm soát (Exit Gate) |
|---|---|---|---|
| **Phase 1 — Khởi động & Thiết kế chi tiết (HLD/LLD)** | **Tuần 1–2** | • Họp Kick-off chốt danh sách nguồn, tiến độ, RACI và kênh phối hợp.<br>• Hoàn thiện tài liệu **Thiết kế tổng thể (HLD)** & **Thiết kế chi tiết (LLD)** (quy hoạch IP/VIP, naming convention bảng đích, chiến lược nạp cho từng bảng, phân quyền RBAC, chính sách retention).<br>• Khách hàng cấp VM (môi trường **UAT** + **Production HA**), cấu hình VIP/HAProxy, chứng chỉ SSL/TLS, mở Firewall và tạo tài khoản DB chỉ-đọc. | Tài liệu HLD/LLD được ký duyệt; hạ tầng VM & Firewall đạt kiểm tra kết nối 100%. |
| **Phase 2 — Cài đặt Production HA & Diễn tập Dự phòng (Failover Drill)** | **Tuần 2–4** | • Dựng đầy đủ cụm HA: 2 App node + 3 PostgreSQL (Patroni) + 2 Redis + 3 SeaTunnel Zeta + 2 Lakekeeper + S3 EC:4 + StarRocks FE×3/CN×2+ (hoặc đấu nối hạ tầng sẵn có).<br>• Tích hợp HTTPS, LDAP/AD, Telegram/SMTP cảnh báo & Bản tin sáng hằng ngày (`deploy/digest`).<br>• **Diễn tập sự cố thực tế (HA/DR Drill):** tắt 1 App node, failover PG primary, tắt 1 node SeaTunnel giữa lúc đang chạy job, tắt 1 node S3, tắt 1 StarRocks FE/CN, và chạy diễn tập `restore_metadata.sh`. | Biên bản **Kiểm thử HA & Khôi phục thảm họa (DR Drill)** ký xác nhận đạt 100%. |
| **Phase 3 — Tích hợp Nguồn & Nạp Lịch sử (Wave Rollout)** | **Tuần 4–6** | • Triển khai theo từng đợt (Wave) để kiểm soát rủi ro:<br>&nbsp;&nbsp;– **Wave 1:** Các hệ thống lõi trọng yếu nhất (Core/Billing/CRM — nhóm báo cáo điều hành).<br>&nbsp;&nbsp;– **Wave 2:** Các hệ thống vệ tinh (Thẻ, ERP, HRM, tệp SSH/CSV, REST API).<br>• Chạy chiến dịch **Nạp bù lịch sử (Historical Backfill)** ngoài giờ cao điểm (`quiet window`).<br>• Bật **Đối soát tự động**, **Cổng sẵn sàng nguồn**, **Cảnh báo trễ hạn** và đấu nối bảng `mart.sync_flag` với hệ thống BI/Data Mart hạ nguồn. | 100% pipeline trong phạm vi hợp đồng đã triển khai, nạp đủ lịch sử và khớp số liệu ban đầu. |
| **Phase 4 — Chạy Song song & Ổn định (Parallel Run / Soak Test)** | **Tuần 6–8** | • Chạy tự động hằng đêm liên tiếp **7–14 ngày** song song với hệ thống ETL cũ (nếu có).<br>• Đối chiếu tự động số liệu & thời gian hoàn tất mỗi sáng (tỷ lệ thành công ≥ 98%, đối soát `MATCH` 100%, hoàn tất trước giờ SLA).<br>• Tinh chỉnh lịch chạy (tránh dồn cùng phút vào 1 nguồn), tối ưu số luồng đọc và chính sách dọn snapshot/retention. | Báo cáo **Parallel Run 7–14 ngày** đạt toàn bộ chỉ tiêu SLA & độ chính xác 100%. |
| **Phase 5 — Đào tạo, Go-Live & Chuyển giao Nghiệm thu** | **Tuần 8–10** | • Tổ chức **3 buổi đào tạo thực hành** trên môi trường UAT:<br>&nbsp;&nbsp;1. *Quản trị hệ thống (Admin/Infra):* cài đặt, nâng cấp offline, giám sát sức khỏe, xử lý sự cố HA, backup/restore.<br>&nbsp;&nbsp;2. *Vận hành dữ liệu (DE):* thêm nguồn mới, wizard 4 bước, xử lý Schema Drift, nạp bù, đối soát, theo dõi Telegram.<br>&nbsp;&nbsp;3. *Khai thác dữ liệu (DA/Business):* SQL Workspace, Saved Queries, biểu đồ, xuất báo cáo.<br>• Cắt chuyển chính thức (**Go-Live**), bàn giao trọn bộ hồ sơ và ký **Biên bản Nghiệm thu Dự án** → chuyển sang giai đoạn **Bảo hành / Hỗ trợ SLA**. | Ký **Biên bản Nghiệm thu & Bàn giao**; kích hoạt kênh hỗ trợ vận hành (L1/L2/L3). |

---

### C2. Ma trận Phân công Trách nhiệm (RACI)

*(R = Thực hiện chính · A = Phê duyệt · C = Tham vấn · I = Nhận thông tin)*

| Hạng mục công việc | Đội Triển khai | PM Khách hàng | Hạ tầng / Mạng KH | DBA Nguồn KH | ATTT KH | Data / BI KH |
|---|---|---|---|---|---|---|
| Chốt HLD/LLD & danh mục bảng nguồn | **R** | **A** | C | C | C | **C** |
| Cấp phát VM, VIP/HAProxy, chứng chỉ SSL | C | I | **R / A** | I | C | I |
| Mở Firewall theo Port Matrix | C | I | **R** | I | **A** | I |
| Cấp tài khoản Read-Only / Standby DB nguồn | C | I | I | **R / A** | C | I |
| Cài đặt phần mềm ETL Hub & cụm SeaTunnel/Lake | **R** | A | C | I | C | I |
| Diễn tập HA / Failover & Backup/Restore DR | **R** | **A** | **R** | I | C | I |
| Cấu hình Pipeline, Đối soát, `SYNC_FLAG` | **R** | I | I | C | I | **C / A** |
| Kiểm tra số liệu Parallel Run & UAT | **R** | **A** | I | C | I | **R** |
| Đào tạo & Chuyển giao vận hành | **R** | **A** | C | I | I | **R** |

---

### C3. Danh mục Hồ sơ Bàn giao Dự án (Deliverables)

1. **Gói phần mềm phát hành Offline:** `dataplatform_ETL-v<ver>-offline.tar.gz` + mã kiểm toàn vẹn `.sha256` + mã nguồn (nếu hợp đồng có bàn giao).
2. **Tài liệu Kiến trúc & Thiết kế (HLD / LLD)** và **Tài liệu Hoàn công (As-Built)** (sơ đồ IP, phân vùng, cấu hình `.env` đã kiểm chuẩn, danh sách pipeline & lịch chạy).
3. **Sổ tay Cài đặt & Nâng cấp** (từ [DEPLOY.md](DEPLOY.md) + [CONFIG.md](CONFIG.md)) và **Sổ tay Vận hành & Xử lý Sự cố — Runbook** (từ [OPERATIONS.md](OPERATIONS.md)).
4. **Tài liệu Hướng dẫn Sử dụng cho Người dùng cuối** ([HUONG_DAN_SU_DUNG_ETL_HUB.docx](HUONG_DAN_SU_DUNG_ETL_HUB.docx)).
5. **Biên bản Kiểm thử HA/DR**, **Báo cáo Parallel Run & Đối soát**, **Tài liệu & Biên bản Đào tạo**, và **Cam kết Hỗ trợ Sau Go-Live (SLA)**.

---

### C4. Quản trị Top 6 Rủi ro Triển khai & Phương án Phòng ngừa

| # | Rủi ro thường gặp khi triển khai tại khách hàng | Ảnh hưởng | Phương án phòng ngừa chủ động |
|---:|---|---|---|
| 1 | **Chậm mở Firewall / chậm cấp tài khoản Standby DB nguồn** | Trễ tiến độ 1–3 tuần | Gửi Port Matrix & yêu cầu tài khoản ngay từ tuần khảo sát; tách rõ điều kiện tiên quyết trong biên bản Kick-off. |
| 2 | **Oracle cũ dùng charset `VN8VN3` / bảng lớn không có khóa số** | Lỗi font hoặc nạp chậm | Image backend đã đóng sẵn **Oracle Instant Client BASIC (đầy đủ)** hỗ trợ `VN8VN3`; bật chế độ chia khúc theo `ROWID` cho bảng Oracle ≥ 5 triệu dòng. |
| 3 | **Hết dung lượng Object Store S3 do giữ snapshot** | Gián đoạn nạp | Quy hoạch dung lượng S3 khả dụng **≥ 2,5–3×** kích thước dữ liệu nén; bật sẵn lịch tự dọn snapshot > 7 ngày lúc 13:30 hằng ngày. |
| 4 | **Môi trường Air-Gap tuyệt đối, cấm tải image/gói từ Internet** | Không cài được | Đóng gói và kiểm thử sẵn bản offline (`make package-offline`) trên máy sạch trước khi mang vào phòng máy khách hàng. |
| 5 | **Pipeline chạy đụng giờ bảo trì/backup của DB nguồn** | Session bị kill (`ORA-00028`) | Khảo sát kỹ cửa sổ bảo trì từng nguồn ở mục A1; dời lịch cron tránh khung giờ đó và tận dụng cơ chế tự thử lại + tự chạy bù. |
| 6 | **Nguồn tự ý thay đổi cấu trúc bảng không báo trước** | Gãy báo cáo hạ nguồn | Bật quét danh mục tự động hằng ngày + cảnh báo **Schema Drift** qua Telegram về thẳng nhóm DE để xử lý ngay trước giờ chốt số. |
