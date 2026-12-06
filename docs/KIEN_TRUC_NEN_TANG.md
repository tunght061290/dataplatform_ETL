# Kiến trúc Nền tảng & Từ điển Dịch vụ — ETL Hub

> Tài liệu này được thiết kế với 2 mục đích:
> 1. **Trình chiếu trực tiếp cho khách hàng / Hội đồng kỹ thuật** khi giới thiệu tổng thể kiến trúc, luồng dữ liệu, cơ chế an toàn và mô hình triển khai HA.
> 2. **Cẩm nang giải thích khái niệm & trả lời câu hỏi sâu** cho người thuyết trình: từng dịch vụ trong hệ thống là gì, sinh ra để giải quyết bài toán nào, tại sao chọn công nghệ đó, điều gì xảy ra nếu dịch vụ đó gặp sự cố, và các thuật ngữ Lakehouse/ETL cốt lõi.

---

## 1. Bức tranh Kiến trúc Tổng thể (4 lớp tách bạch)

ETL Hub theo triết lý **Modern Open Lakehouse**: tách biệt hoàn toàn **lớp điều khiển (Control Plane)**, **lớp thực thi di chuyển dữ liệu (Data Plane)**, **lớp lưu trữ chuẩn mở (Open Storage & Table Format)** và **lớp truy vấn khai thác (Query Engine)**.

```mermaid
flowchart TB
    subgraph L1["1. LỚP NGUỒN NGHIỆP VỤ (Chỉ đọc — Read-Only)"]
        direction LR
        S1["Oracle 11g–23ai<br/>(JDBC · ROWID · Partition)"]
        S2["PostgreSQL / MySQL<br/>SQL Server (JDBC)"]
        S3["Tệp phẳng S3/Local<br/>(CSV · JSON · Parquet)"]
        S4["REST API (JSON)<br/>& Snapshot SSH/SFTP"]
    end

    subgraph L2["2. LỚP ĐIỀU KHIỂN & ĐIỀU PHỐI — ETL HUB CONTROL PLANE"]
        direction TB
        NGX["Nginx Reverse Proxy (:80/:443)<br/>Phục vụ React SPA + Security Headers"]
        API["FastAPI (app-api)<br/>REST API · Auth JWT/LDAP · RBAC · AES-256 · Audit"]
        DAG["Dagster (daemon + webserver)<br/>Bộ não điều phối: Lịch Cron · 10 Sensor · Chuỗi phụ thuộc"]
        WRK["Arq Worker (app-worker)<br/>Tác vụ nền: Health · SYNC_FLAG · SSH Snapshot · Backup"]
        PG["PostgreSQL (Metadata DB)<br/>Cấu hình · Lịch sử chạy · Catalog · Audit<br/>(KHÔNG chứa dữ liệu nghiệp vụ)"]
        RD["Redis<br/>Hàng đợi Arq · Cache cài đặt · Heartbeat · Lock"]

        NGX --> API
        API <--> PG
        API <--> RD
        API <--> DAG
        DAG <--> PG
        WRK <--> RD
        WRK <--> PG
    end

    subgraph L3["3. LỚP XỬ LÝ DỮ LIỆU — DATA PLANE"]
        ST["Cụm Apache SeaTunnel Zeta (1..n node · Hazelcast)<br/>Mỗi bảng 1 job độc lập · Đọc song song · Chuyển đổi kiểu · Ghi Parquet"]
    end

    subgraph L4["4. LỚP LAKEHOUSE MỞ & KHAI THÁC"]
        direction LR
        LK["Iceberg REST Catalog<br/>(Lakekeeper :8181)<br/>Sổ mục lục & Snapshot"]
        S3["Object Store S3<br/>(MinIO / SeaweedFS / Ceph :9000)<br/>Kho tệp Parquet + Metadata"]
        SR["StarRocks MPP (FE + CN)<br/>Kiểm đếm WAP · Đối soát · SYNC_FLAG<br/>SQL Workspace · OLAP < 1 giây"]
        BI["Công cụ khai thác mở<br/>BI · Trino · Spark · Flink · AI"]

        LK <--> S3
        SR <--> LK
        SR <--> S3
        BI <--> LK
        BI <--> SR
    end

    S1 & S2 & S3 & S4 -->|"Đọc song song (Read-Only)"| ST
    DAG -->|"Gửi job HOCON & theo dõi (:5801)"| ST
    ST -->|"Ghi nhánh tạm Iceberg (WAP)"| LK
    ST -->|"Ghi tệp Parquet"| S3
    DAG -->|"Kiểm đếm · Công bố · Refresh · Đối soát"| SR
    DAG -->|"Công bố nhánh / Tag Rollback / Dọn GC"| LK
    WRK -->|"Cập nhật bảng cờ SYNC_FLAG"| SR
    API -->|"Truy vấn SQL Workspace"| SR
```

> **Nguyên tắc vàng cần nhấn mạnh khi trình chiếu:**
> - **Dữ liệu nghiệp vụ KHÔNG BAO GIỜ đi qua API, PostgreSQL hay Redis của ETL Hub.** Control Plane chỉ truyền lệnh điều phối; toàn bộ luồng dữ liệu lớn chảy trực tiếp theo đường ngắn nhất: **`Nguồn → SeaTunnel Zeta → S3/Iceberg`**.
> - **Không khóa chặt công nghệ (Zero Vendor Lock-in):** Dữ liệu lưu ở định dạng chuẩn mở **Apache Iceberg + Parquet** trên S3. Hôm nay khai thác bằng StarRocks, ngày mai bổ sung Trino, Spark, Flink hay nền tảng AI đều đọc thẳng cùng một bộ bảng mà không cần sao chép lại.

---

## 2. Vòng đời Chi tiết một Lượt Nạp Dữ liệu (End-to-End Flow)

Biểu đồ tuần tự dưới đây minh hoạ chính xác từng bước tự động diễn ra khi một pipeline chạy — đây cũng là câu trả lời trọn vẹn khi khách hàng hỏi *"Làm sao đảm bảo lỗi giữa chừng không làm hỏng báo cáo?"*:

```mermaid
sequenceDiagram
    autonumber
    actor User as Người vận hành / Lịch Cron
    participant Dag as Dagster Orchestrator
    participant Src as CSDL Nguồn (Read-Only)
    participant ST as Cụm SeaTunnel Zeta
    participant Ice as Iceberg (Lakekeeper + S3)
    participant SR as StarRocks (FE + CN)
    participant Alert as Telegram / SYNC_FLAG

    User->>Dag: Kích hoạt chạy (Thủ công / Cron / Sau pipeline khác)
    opt Có bật Cổng sẵn sàng (Readiness Gate)
        Dag->>Src: Kiểm tra bảng cờ nguồn (vd: EOD = CLOSED)
        Src-->>Dag: Đã chốt sổ → Cho phép chạy
    end
    Dag->>Src: Kiểm tra Schema Drift & giới hạn phiên (SESSIONS_PER_USER)
    Dag->>ST: Sinh cấu hình HOCON & gửi mỗi bảng 1 job độc lập
    ST->>Src: Đọc song song nhiều luồng (theo khóa số / ROWID / partition)
    ST->>Ice: Ghi tệp Parquet vào NHÁNH TẠM (Iceberg WAP Branch)
    Note over Ice,SR: Nhánh chính (main) KHÔNG thay đổi — người dùng BI vẫn xem dữ liệu cũ ổn định
    ST-->>Dag: Hoàn tất ghi nhánh tạm (N dòng)
    Dag->>SR: Kiểm đếm số dòng thực tế trên nhánh tạm (Audit)
    alt Đủ số dòng & hợp lệ
        Dag->>Ice: Công bố nguyên tử (Fast-Forward nhánh tạm → main) + Tạo Tag Rollback (giữ 7 ngày)
        Dag->>SR: Chạy REFRESH EXTERNAL TABLE (xóa cache metadata)
        Dag->>Alert: Cập nhật bảng cờ mart.sync_flag (STATUS=SUCCESS, COUNT_MATCH=1)
        Note over Dag,SR: Sau 5 phút: Sensor Đối soát đếm độc lập Nguồn ↔ StarRocks → ghi MATCH/UNMATCH
    else Lỗi mạng / Thiếu dòng / Đứt nguồn
        Dag->>Ice: HỦY nhánh tạm — Bảng đích giữ nguyên 100% dữ liệu trước đó
        Dag->>Alert: Bắn cảnh báo Telegram kèm nguyên nhân & nút "Chạy lại bảng lỗi"
    end
```

---

## 3. Từ điển Chi tiết Từng Dịch vụ & Thành phần Hệ thống

Mỗi mục dưới đây trả lời đủ 4 câu hỏi khách hàng kỹ thuật hay hỏi nhất: **Là gì? · Làm gì trong ETL Hub? · Tại sao chọn? · Nếu chết thì sao?**

### 3.1. Nhóm Control Plane (Stack ứng dụng trong Docker Compose)

| Dịch vụ / Container | Khái niệm & Vai trò | Tại sao dùng trong nền tảng này? | Khi dịch vụ này gặp sự cố? |
|---|---|---|---|
| **Nginx** (`etl_nginx`) | **Reverse Proxy & Web Gateway.** Cổng vào duy nhất (`:80/:443`) phục vụ giao diện React SPA tĩnh và chuyển tiếp `/api/v1/*`, WebSocket tới FastAPI. | Che giấu toàn bộ port nội bộ; gắn sẵn header bảo mật (CSP, X-Frame-Options, HSTS over HTTPS); khóa endpoint `/ready` chỉ cho phép dải mạng nội bộ gọi. | Người dùng tạm không mở được web, nhưng **các pipeline đang chạy nền trong Dagster & SeaTunnel vẫn chạy bình thường**. Autoheal tự khởi động lại trong ~10–15s. |
| **React SPA** (đóng gói trong `etl_nginx`) | **Giao diện web tự phục vụ** (React + TypeScript + Tailwind + Monaco SQL Editor), 100% tiếng Việt/Anh. | Giúp Data Engineer, Data Analyst và Admin khai báo kết nối, tạo pipeline bằng Wizard 4 bước, giám sát, nạp bù, đối soát và viết SQL ngay trên trình duyệt — **không cần SSH hay viết script**. | Tĩnh hoàn toàn trên Nginx, không giữ trạng thái nghiệp vụ; nháp Wizard tự lưu trên trình duyệt. |
| **FastAPI (`etl_api`)** | **Backend API chính** (Python 3.12 async, chạy đa worker Uvicorn). | Xử lý xác thực (JWT RS256 + cookie bảo mật + LDAP/AD), phân quyền RBAC, mã hóa mật khẩu nguồn AES-256-GCM, kiểm tra kết nối thật (kèm chặn SSRF theo CIDR), sinh cấu hình SeaTunnel HOCON, thực thi truy vấn SQL Workspace và ghi Audit Log. | Web tạm mất API; lượt đang chạy trong Dagster không bị ảnh hưởng. Khi triển khai HA (2 node API sau HAProxy), mất 1 node hoàn toàn không gián đoạn. |
| **Arq Worker (`etl_worker`)** | **Tiến trình xử lý tác vụ nền bất đồng bộ** (chạy trên hàng đợi Redis). | Gánh các tác vụ định kỳ nhẹ nhưng quan trọng để không làm nặng API hay Dagster: thu thập snapshot sức khỏe hệ thống mỗi phút, bảo trì & đối chiếu bảng cờ `SYNC_FLAG`, tự chữa các giao dịch công bố Iceberg bị ngắt giữa chừng (`batch_publish_healer`), nạp Snapshot SSH/SFTP, và sao lưu `pg_dump` tự động lúc 01:40 hằng đêm. | Không làm chết pipeline đang chạy. Khi sống lại sẽ tiếp tục xử lý hàng đợi và cập nhật lại `SYNC_FLAG` / health. |
| **Dagster (`etl_dagster_daemon` + `etl_dagster_web`)** | **Bộ não điều phối (Data Orchestrator).** Gồm `webserver` (giao diện vận hành kỹ thuật & GraphQL API nhận lệnh từ FastAPI) và `daemon` (chạy 10 sensor & lịch bảo trì). | Quản lý toàn bộ vòng đời chạy pipeline: lịch cron theo giờ VN, chuỗi phụ thuộc giữa các pipeline, cổng sẵn sàng nguồn, gửi job sang SeaTunnel, theo dõi tiến độ, kiểm đếm & công bố Iceberg WAP, **tự chạy bù lượt lịch bị lỡ** (`batch_freshness_reconciler`), **tự thử lại bảng lỗi**, **dọn job SeaTunnel mồ côi** (`batch_orphan_job_reaper`), kích hoạt đối soát và dọn rác Lakehouse. | Nếu daemon chết giữa lúc đang chạy, lượt đang chạy chuyển sang trạng thái mồ côi → bộ quét dừng job SeaTunnel thừa và khi daemon lên lại (hoặc bật trên node dự phòng), sensor tự chạy bù lượt bị lỡ. *(Lưu ý HA: Dagster chỉ chạy 1 daemon active + 1 standby).* |
| **PostgreSQL (`etl_postgres`)** | **CSDL Metadata nội bộ** (chứa 2 DB: `dataplatform` và `dagster_storage`). | Lưu định nghĩa kết nối (mật khẩu mã hóa AES-256-GCM), cấu hình pipeline, danh mục bảng nguồn đã quét, lịch sử lượt chạy, kết quả đối soát, người dùng/phân quyền, nhật ký kiểm toán. **Tuyệt đối không lưu dữ liệu nghiệp vụ của bảng nguồn.** | Là thành phần trọng yếu (`critical: true`). Có backup `pg_dump` tự động hằng đêm (giữ 14 bản). Môi trường production triển khai cụm 3 node **Patroni + etcd** tự chuyển primary trong vài chục giây. |
| **Redis (`etl_redis`)** | **Bộ nhớ đệm & Hàng đợi thông điệp tốc độ cao (In-Memory Store).** | Làm broker cho Arq Worker, lưu cache cấu hình có phiên bản, lưu nhịp tim tiến trình (API/Worker/Dagster) và snapshot sức khỏe hệ thống, chống chạy trùng lượt. | Là thành phần trọng yếu cho hàng đợi worker. Môi trường production chạy Primary/Replica + VIP. Không chứa dữ liệu bền vững khó khôi phục. |
| **Autoheal (`etl_autoheal`)** | **Dịch vụ tự phục hồi container** (tuỳ chọn theo chính sách bảo mật Docker socket). | Theo dõi Docker `HEALTHCHECK` mỗi 10 giây; nếu container có nhãn `autoheal=true` rơi vào trạng thái `unhealthy`, tự động restart có kiểm soát. | Nếu môi trường khách hàng cấm gắn Docker socket, có thể tắt và dùng Kubernetes / systemd / giám sát ngoài thay thế. |

---

### 3.2. Nhóm Data Plane & Lakehouse (Xử lý, Lưu trữ & Truy vấn)

| Dịch vụ | Khái niệm & Vai trò | Tại sao chọn thay vì công cụ truyền thống? | Khi dịch vụ này gặp sự cố? |
|---|---|---|---|
| **Apache SeaTunnel Zeta** (`etl_seatunnel`, cụm Hazelcast 1..n node) | **Động cơ tích hợp dữ liệu (ETL Engine) phân tán thế hệ mới**, dùng engine gốc **Zeta** (dựa trên Hazelcast) thay vì phụ thuộc Spark/Flink/Hadoop. | • **Siêu nhẹ & khởi động tức thì:** Không cần dựng cụm Hadoop/YARN hay chờ Spark driver khởi động 30–60s cho mỗi bảng.<br>• **Đọc song song thông minh:** Chia 1 bảng lớn thành 4–10 luồng đọc song song (theo khóa số, Oracle `ROWID`, partition), đạt đỉnh **500.000 dòng/giây** trên 1 node production.<br>• **Độc lập từng bảng:** Mỗi bảng 1 job riêng; 1 bảng lỗi không kéo sập các bảng khác.<br>• **Mở rộng ngang:** Thêm node SeaTunnel vào cụm Hazelcast là tăng thông lượng tuyến tính.<br>• *(Lưu ý kỹ thuật: dùng custom image từ `seatunnel/Dockerfile` đã tích hợp ojdbc8/pg/mysql/mssql và gỡ driver openGauss xung đột).* | Ở cụm HA 3 node, **mất 1 node cụm vẫn hoạt động với 2/3 công suất**; các bảng đang nạp trên node hỏng tự động được thử lại trên node còn sống. |
| **Apache Iceberg** (Open Table Format) | **Định dạng bảng dữ liệu mở cho Lakehouse** — lớp trừu tượng nằm trên các tệp Parquet trong Object Store S3. | Biến kho tệp S3 thô thành **bảng dữ liệu có tính chất ACID như CSDL**:<br>• **Transaction & Snapshot:** Mọi lần ghi tạo 1 snapshot bất biến, người đọc không bao giờ thấy dữ liệu đang ghi dở.<br>• **Branch & Tag (như Git cho dữ liệu):** Cho phép cơ chế công bố an toàn WAP và giữ tag rollback 7 ngày.<br>• **Time Travel:** Khôi phục lại dữ liệu trước thời điểm nạp lỗi mà không cần kéo lại từ nguồn.<br>• **Schema Evolution:** Thêm/đổi kiểu cột an toàn không cần viết lại hàng TB file cũ.<br>• **Chuẩn mở:** Mọi engine (StarRocks, Trino, Spark, Flink, DuckDB) đều đọc chung. | Không phải tiến trình riêng — là chuẩn lưu trữ metadata + Parquet trên S3, được quản trị vòng đời tự động mỗi ngày lúc 13:30 (hết hạn snapshot > 7 ngày, cách ly file mồ côi 7 ngày trong `_gc_quarantine/` trước khi xóa thật). |
| **Iceberg REST Catalog — Lakekeeper** (`infra_lakekeeper`) | **Sổ mục lục chuẩn mở của Lakehouse** (triển khai giao thức chuẩn Apache Iceberg REST Catalog). | Đóng vai trò "người giữ sổ cái trung tâm": quản lý danh sách namespace (`raw`), tên bảng, schema hiện tại và con trỏ trỏ tới file metadata snapshot mới nhất. Nhờ chuẩn REST Catalog, SeaTunnel (ghi), PyIceberg (công bố/dọn rác) và StarRocks/Trino/Spark (đọc) luôn thống nhất một sự thật duy nhất (Single Source of Truth). | Không trạng thái (stateless, metadata lưu ở DB PostgreSQL phía sau) → trên production chạy 2+ instance sau HAProxy, mất 1 node không gián đoạn. |
| **Object Storage S3 — MinIO / SeaweedFS / Ceph** (`infra_minio`) | **Kho lưu trữ đối tượng tương thích giao thức S3** chứa toàn bộ tệp dữ liệu Parquet nén và metadata Iceberg. | Chi phí lưu trữ rẻ hơn rất nhiều so với ổ đĩa SAN/CSDL quan hệ; tách biệt hoàn toàn lưu trữ (Storage) và tính toán (Compute); nén Parquet giảm dung lượng gấp **4–8 lần** so với CSDL nguồn (63,2 tỷ bản ghi chỉ chiếm 6,2 TB Parquet). | Trên production chạy tối thiểu 4 node với **Erasure Coding (EC:4)** — chịu mất hoàn toàn 1 node (hoặc nhiều ổ đĩa) mà vẫn đọc/ghi bình thường không mất dữ liệu. |
| **StarRocks MPP** (`infra_starrocks_fe` + `infra_starrocks_cn`) | **Hệ quản trị truy vấn phân tích song song hàng loạt (MPP OLAP Engine)** gồm 2 loại node:<br>• **FE (Frontend):** Tiếp nhận SQL, phân tích cú pháp, lập kế hoạch thực thi, quản lý quyền và metadata catalog.<br>• **CN (Compute Node):** Thực thi quét Parquet trực tiếp từ S3 (không lưu bản sao dữ liệu vĩnh viễn, chỉ cache nóng trên NVMe/RAM) để xử lý `JOIN`, `GROUP BY`, `COUNT` cực nhanh. | Đảm nhiệm **vai trò kép** trong ETL Hub:<br>1. **Engine nội bộ của nền tảng:** Kiểm đếm số dòng trước khi công bố WAP, lấy mốc `MAX(watermark)`, thực hiện Đối soát tự động, lưu bảng native `mart.sync_flag` cho hạ nguồn, và chạy truy vấn trong **SQL Workspace**.<br>2. **Engine phân tích tốc độ cao:** Truy vấn tổng hợp 3 triệu dòng trong **~0,67 giây** và JOIN liên nguồn 4,1 triệu dòng (PG × MySQL) trong **< 1 giây** ngay trên tệp Iceberg Parquet (không cần nạp thêm vào bảng nội bộ của StarRocks!). | • **FE HA:** 3 node (1 Leader + 2 Follower), tự bầu Leader mới khi mất 1 node.<br>• **CN HA:** 2+ node, mất 1 CN truy vấn tự điều phối sang CN còn lại.<br>• **Mất cả cụm StarRocks:** ETL Hub chủ động **không công bố** dữ liệu chưa kiểm đếm, giữ nguyên dữ liệu cũ an toàn. |

---

## 4. Giải thích 10 Khái niệm Nghiệp vụ & Cơ chế An toàn "Ăn điểm"

Phần này giúp người trình bày giải thích cực kỳ dễ hiểu cho cả Lãnh đạo nghiệp vụ lẫn Ban Kiến trúc khi được hỏi sâu:

| Khái niệm | Giải thích bằng ngôn ngữ dễ hiểu (để nói khi demo) | Giá trị thực tế mang lại |
|---|---|---|
| **1. WAP (Write – Audit – Publish)** *(Công bố an toàn)* | Giống như soạn thảo văn bản trên bản nháp rồi mới phát hành: SeaTunnel **ghi** dữ liệu mới lên một *nhánh tạm* (Iceberg branch) → Hệ thống **kiểm đếm** (Audit) đủ số dòng → Chỉ khi khớp mới **công bố** (Publish) lật nhánh chính trong 1 tích tắc, đồng thời đóng dấu **Tag Rollback** giữ 7 ngày. | Lỗi mạng, đứt nguồn, hết bộ nhớ giữa chừng **không bao giờ làm trắng hay hỏng bảng đích**. Người dùng BI đang chạy báo cáo không bị gián đoạn. |
| **2. Bảo vệ DB nguồn (`SESSIONS_PER_USER` & Trần luồng đọc)** | Hệ thống chỉ dùng tài khoản **Read-Only** (khuyến nghị trỏ Standby/Read Replica). Khi kết nối Oracle, nền tảng tự hỏi giới hạn phiên tối đa của tài khoản đó, khống chế số luồng đọc song song (mặc định ≤ 10 luồng/nguồn), và tự xếp hàng chờ nếu nguồn đang bận. | Chống tuyệt đối lỗi `ORA-02391` và đảm bảo hoạt động ETL ban đêm/ban ngày **không làm chậm hệ thống Core** đang phục vụ khách hàng. |
| **3. Chia luồng đọc song song (Partition Split / ROWID Split)** | Thay vì 1 luồng đọc tuần tự cả bảng 3–50 triệu dòng mất hàng giờ, SeaTunnel cắt bảng thành 4–10 khúc độc lập (theo dải khóa số `id`, phân vùng bảng, hoặc địa chỉ vật lý `ROWID` trên Oracle cho bảng ≥ 5 triệu dòng) rồi đọc đồng thời. | Rút thời gian nạp từ hàng giờ xuống còn vài chục giây đến vài phút (trên lab 1 node: **3 triệu dòng trong 57–73 giây**; trên production: **≤ 25 phút xong cả đợt T-1**). |
| **4. 4 chiến lược Nạp tăng dần (Incremental)** | Phân biệt rạch ròi theo bản chất dữ liệu:<br>• **`> mốc` (Append):** chỉ nối thêm dòng mới (giao dịch, log).<br>• **Từ mốc `≥`:** bỏ qua lịch sử quá cũ.<br>• **Lát ngày T-1 (1 ngày):** xoá đúng lát ngày hôm qua rồi nạp lại (idempotent 100%).<br>• **Cửa sổ trượt N ngày (vd 7 ngày):** xoá và nạp lại cả 7 ngày gần nhất. | Giải quyết triệt để bài toán **dữ liệu bị `UPDATE` trong vài ngày gần đây** mà không bị trùng bản ghi (lỗi kinh điển của các script chỉ dùng `> updated_at`). |
| **5. Cổng sẵn sàng nguồn (Readiness Gate)** | Trước khi kéo dữ liệu, pipeline hỏi một bảng cờ chốt sổ ở nguồn (ví dụ `dwh.etl_eod_flag` có `status = 'CLOSED'`). Nếu nguồn chưa chốt sổ xong, pipeline chuyển sang trạng thái chờ (`waiting_source`) thay vì kéo dữ liệu dở dang. | Chấm dứt cảnh báo cáo sáng ra bị thiếu số vì chạy lịch cứng lúc 01:00 trong khi Core đến 01:45 mới chốt EOD xong. |
| **6. Cờ đồng bộ hạ nguồn (`SYNC_FLAG`)** | Sau khi từng bảng nạp & công bố thành công, ETL Hub tự ghi 1 bản ghi chuẩn hóa vào bảng `mart.sync_flag` trên StarRocks (`STATUS='SUCCESS'`, `FLAG_DONE=1`, `SOURCE_COUNT`, `TARGET_COUNT`, `COUNT_MATCH=1`, `DONE_TIME`). | Các hệ thống hạ nguồn (Data Mart, BI, AI, báo cáo điều hành) chỉ cần nhìn cờ này để tự động chạy tiếp đúng thời điểm, không cần đoán giờ. |
| **7. Đối soát tự động (Reconciliation)** | Sau mỗi lượt nạp thành công 5 phút (hoặc bấm *Đối soát ngay*), nền tảng đếm độc lập số dòng của cùng ngày nghiệp vụ ở **CSDL Nguồn** và **StarRocks Đích**, ghi lịch sử `MATCH` / `UNMATCH` / `ERROR` và bắn cảnh báo Telegram ngay nếu lệch dù chỉ 1 dòng. | Trả lời thẳng câu hỏi của kiểm toán & lãnh đạo: *"Bằng chứng đâu để tôi tin 100% dữ liệu trên Lake khớp với hệ thống gốc?"* |
| **8. Nạp bù theo dải / Chiến dịch (Range Backfill)** | Khi nguồn phát hiện tính sai số liệu 3 ngày tuần trước, người vận hành chỉ cần chọn dải `Từ ngày → Đến ngày`: hệ thống tự cắt nhỏ, **xoá đúng 3 ngày đó ở Iceberg rồi nạp lại tuần tự**, tự tránh khung giờ cao điểm (`quiet window`) và tạm dừng nếu có lỗi. | Không cần xóa cả bảng lịch sử nhiều năm, không phải viết lệnh xóa thủ công rủi ro. |
| **9. Phát hiện thay đổi cấu trúc (Schema Drift)** | Mỗi lần quét catalog và trước mỗi lượt chạy, nền tảng so sánh cấu trúc cột hiện tại của nguồn với snapshot lần trước. Nếu đội Core thêm/xóa/đổi kiểu cột, hệ thống lập tức phát hiện, ghi nhận và gửi cảnh báo cho DE duyệt chủ động. | Tránh tình trạng pipeline chết bất ngờ lúc 2 giờ sáng chỉ vì bên nghiệp vụ thêm 1 cột mới mà không báo trước. |
| **10. Tự phục hồi vận hành (Self-Healing)** | Gồm 4 cơ chế chạy ngầm tự động:<br>• **Freshness Reconciler:** tự chạy bù các lượt lịch bị lỡ khi máy bảo trì/khởi động lại.<br>• **Partial Success & Auto-Retry:** bảng lỗi không kéo hỏng bảng đúng; tự thử lại riêng bảng lỗi.<br>• **Orphan Job Reaper:** tự dọn job SeaTunnel treo/mồ côi khi tiến trình điều khiển bị ngắt.<br>• **OOM & Heartbeat Watchdog:** giám sát cgroup RAM & nhịp tim, cảnh báo Telegram trước khi sập dịch vụ. | Tỷ lệ thành công duy trì **98,3%+** trong vận hành thực tế 30 ngày với rất ít can thiệp thủ công. |

---

## 5. Kiến trúc Triển khai Production Có Dự phòng (HA — 1 đến 20 TB)

Khi khách hàng hỏi *"Lên môi trường thật chạy hàng trăm triệu dòng/ngày thì triển khai thế nào để không có điểm lỗi đơn (SPOF)?"*, trình chiếu sơ đồ và bảng định cỡ chuẩn sau (khớp [DEPLOY.md](DEPLOY.md) & Slide 24–25):

```mermaid
flowchart LR
    USR["Người dùng / BI"] --> HAP["VIP · HAProxy ×2<br/>(Keepalived · HTTPS :443)"]
    HAP --> APP1["App Node 1<br/>Nginx · API · Worker<br/>Dagster Daemon (Active)"]
    HAP --> APP2["App Node 2<br/>Nginx · API · Worker<br/>Dagster Daemon (Standby)"]
    APP1 & APP2 --> PGHA["PostgreSQL ×3<br/>(Patroni + etcd · Sync)"]
    APP1 & APP2 --> RDHA["Redis ×2<br/>(Primary/Replica + VIP)"]
    APP1 & APP2 --> STHA["SeaTunnel Zeta ×3<br/>(Hazelcast Cluster · 32GB Heap/node)"]
    STHA --> LKHA["Lakekeeper REST ×2<br/>(Stateless)"]
    STHA --> S3HA["Object Store S3 ×4<br/>(MinIO/Ceph · EC:4)"]
    LKHA --> S3HA
    APP1 & APP2 --> SRFE["StarRocks FE ×3<br/>(1 Leader + 2 Follower)"]
    SRFE --> SRCN["StarRocks CN ×2+<br/>(NVMe Cache Iceberg)"]
    SRCN --> S3HA
    SRCN --> LKHA
```

| Thành phần | Số node | Cấu hình gợi ý / node | Cơ chế chịu lỗi (HA) |
|---|---:|---|---|
| Ứng dụng ETL Hub (+ HAProxy, Lakekeeper, Redis) | 2 | 16 vCPU · 32 GB RAM · 200 GB SSD | API/Worker chạy Active-Active; Dagster Daemon Active-Standby (mất 1 node chuyển VIP + bật daemon dự phòng, lượt lỡ tự chạy bù) |
| PostgreSQL (Metadata + Dagster + Catalog DB) | 3 | 8 vCPU · 32 GB RAM · 500 GB SSD | Patroni + etcd, tự failover primary trong vài chục giây |
| Cụm SeaTunnel Zeta | 3 | 16 vCPU · 64 GB RAM · 200 GB SSD | Cụm Hazelcast, mất 1 node vẫn còn 2/3 công suất, job tự thử lại |
| Object Store S3 (MinIO phân tán / Ceph) | 4 | 8 vCPU · 32 GB RAM · 4 × 8 TB | Erasure Coding EC:4 (~96 TB khả dụng), chịu mất 1 node |
| StarRocks FE (nội bộ) | 3 | 8 vCPU · 32 GB RAM · 200 GB SSD | 1 Leader + 2 Follower, tự bầu Leader |
| StarRocks CN (nội bộ) | 2–3 | 16 vCPU · 64 GB RAM · 1 TB NVMe | Mất 1 CN vẫn truy vấn bình thường; mở rộng thêm CN nếu dùng làm BI chính |
| **Tổng (dựng mới hoàn toàn)** | **17–18 VM** | **~192–208 vCPU · 704–768 GB RAM** | **Chỉ còn 5–8 VM** nếu dùng chung S3, StarRocks và PostgreSQL HA sẵn có của khách hàng |

---

## 6. Bộ Câu hỏi Phản biện Kiến trúc hay gặp (Cheat-Sheet trả lời nhanh)

| Câu hỏi của khách hàng / Hội đồng kỹ thuật | Cách trả lời chuẩn xác, thuyết phục |
|---|---|
| **1. "Sao không dùng Apache Airflow + Spark hoặc viết script Python cho quen?"** | Airflow là công cụ lập lịch đa năng nhưng **không có sẵn connector/UI tạo luồng ETL**: mỗi bảng mới DE vẫn phải viết code Python/PySpark, tự xử lý chia luồng, tự viết đối soát, tự quản lý schema drift và dễ bị vỡ khi sửa code. Spark thì nặng nề (cần cụm lớn, khởi động chậm). **ETL Hub** đóng gói trọn bộ **UI tự phục vụ + SeaTunnel siêu nhẹ + Iceberg WAP + Đối soát + `SYNC_FLAG`** — thêm bảng mới chỉ mất 60 giây, không phụ thuộc 1 cá nhân viết script. |
| **2. "Dữ liệu nghiệp vụ có bị lưu đúp ở PostgreSQL hay StarRocks không?"** | **Tuyệt đối KHÔNG.** Dữ liệu chỉ lưu **1 bản duy nhất** dưới dạng tệp Parquet chuẩn Apache Iceberg trên S3. PostgreSQL của ETL Hub chỉ lưu metadata nhỏ (~vài chục MB). StarRocks đọc trực tiếp Parquet từ S3 qua `iceberg_catalog` (chỉ cache tạm trên RAM/NVMe để tăng tốc truy vấn), không nhân bản dữ liệu. |
| **3. "Tại sao phải có cả Lakekeeper và StarRocks? Bỏ một trong hai được không?"** | Mỗi thành phần giữ 1 vai trò tách bạch: **Lakekeeper** là *Catalog mở* quản lý phiên bản/nhánh/tag Iceberg để nhiều engine khác nhau (StarRocks, Trino, Spark, Flink) đọc chung mà không bị lệ thuộc một hãng. **StarRocks** là *Query Engine* tốc độ cao để kiểm đếm WAP, lấy watermark, đối soát và phục vụ SQL Workspace. Tách 2 lớp này giúp hệ thống vừa nhanh (< 1 giây) vừa mở hoàn toàn về sau. |
| **4. "Mạng nội bộ ngân hàng/doanh nghiệp không có Internet (Air-Gap) có cài được không?"** | **Cài đặt hoàn toàn offline.** Dự án đã có sẵn script `scripts/package-release.sh` đóng gói toàn bộ Docker images, compose, cấu hình, tài liệu thành 1 tệp `.tar.gz` duy nhất kèm checksum `.sha256` và lệnh `./install-offline.sh`. |
| **5. "Hệ thống có bảo mật mật khẩu nguồn và phân quyền chặt chẽ không?"** | Mật khẩu kết nối nguồn mã hóa **AES-256-GCM** trước khi lưu DB, không bao giờ trả về qua API hay lộ trong file cấu hình chạy. Xác thực bằng **JWT RS256** (hỗ trợ tích hợp **LDAP/AD** doanh nghiệp), chặn SSRF bằng danh sách dải IP nguồn cho phép (`INTERNAL_DB_ALLOWED_CIDRS`), phân quyền **5 vai trò chuẩn + Vai trò tuỳ chỉnh** bật/tắt tới từng màn hình, và ghi đầy đủ **Audit Log** + **Access History** (ai đã truy vấn bảng nào lúc mấy giờ). |
| **6. "Có hỗ trợ CDC thời gian thực (real-time) không?"** | Trả lời thẳng thắn & chuyên nghiệp: Phiên bản hiện tại tập trung **100% vào Batch ETL chuẩn xác, ổn định và dễ vận hành** (tần suất linh hoạt từ mỗi vài phút/giờ đến T-1 hằng ngày, có cửa sổ trượt & cổng EOD), giúp tránh gánh nặng quản trị redo log / binlog / Debezium lên các hệ thống Core nhạy cảm. |
| **7. "Tốc độ thực tế đạt bao nhiêu? Có số liệu chứng minh không?"** | • **Đo trực tiếp trên máy lab đơn (1 node SeaTunnel 3 GB heap):** 1,2 triệu dòng PG trong **35 giây**; 3 triệu dòng PG trong **73 giây**; 3 triệu dòng MySQL trong **57 giây** (~34K–53K dòng/s E2E); truy vấn StarRocks JOIN 4,1 triệu dòng đa nguồn trong **0,98 giây**.<br>• **Đo thực tế 30 ngày trên môi trường production (Slide 23):** đỉnh **500.000 dòng/giây**, **724 triệu dòng/ngày** (đỉnh tháng 2,24 tỷ), quản lý **63,2 tỷ bản ghi (6,2 TB Parquet nén)**, hoàn tất toàn bộ đợt T-1 trong **≤ 25 phút**, tỷ lệ thành công **98,3%**. |
