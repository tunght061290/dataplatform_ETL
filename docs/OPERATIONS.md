# Vận hành

Thao tác trên giao diện (kèm ảnh chụp từng bước) nằm trong
[HUONG_DAN_SU_DUNG_ETL_HUB.docx](HUONG_DAN_SU_DUNG_ETL_HUB.docx). Tài liệu này dành cho
người vận hành hệ thống.

## Hằng ngày

- **Tổng quan** (trang chủ): pipeline/bảng lỗi ở lượt gần nhất, phân tích theo hệ thống nguồn.
- **Giám sát → Lượt chạy**: từng lượt, thời gian, số dòng đọc/ghi, lỗi theo bảng.
- **Telegram**: lỗi pipeline (một luồng tin theo pipeline, đóng lại khi lượt sau thành
  công), nguồn trễ, hạ tầng (dịch vụ chết, tiến trình bị OOM-kill, sắp hết bộ nhớ).
  Bản tin hằng ngày: [deploy/digest/README.md](../deploy/digest/README.md).

Tin "chờ dữ liệu nguồn" không phải lỗi nền tảng: lượt lịch chờ cờ nguồn tới tối đa
`BATCH_READINESS_SCHEDULE_WAIT_MINUTES`, sau đó lượt lịch kế tiếp tự lấy bù.

## Chạy lại, nạp bù

| Muốn | Làm |
|---|---|
| Chạy lại cả pipeline | Chi tiết pipeline → **Chạy ngay** |
| Chạy lại một bảng | Tab Tổng quan → khung Bảng → nút ▶ ở dòng bảng đó |
| Chạy lại các bảng lỗi của một lượt | Tab Lịch sử chạy → biểu tượng ↻ cạnh trạng thái "Thành công một phần" |
| Lấy lại đúng một dải ngày/kỳ | **Nạp bù** → dải từ–đến. Đích bị xoá đúng dải đó (trong phạm vi bộ lọc `where` của bảng) rồi nạp lại |
| Lấy lại nhiều kỳ | Chiến dịch nạp bù: các phần chạy tuần tự, tạm dừng khi lỗi, nhường giờ `BATCH_BACKFILL_QUIET_WINDOW` |
| Nạp lại toàn bộ bảng | Chỉ khi chắc chắn nguồn còn đủ lịch sử. Bảng nguồn chỉ giữ N ngày thì nạp lại toàn bộ sẽ **mất** lịch sử cũ trong lake |

Nạp bù cần xác nhận định dạng cột mốc trong cấu hình bảng (wizard bước Đồng bộ).
Bảng đích có tag rollback cho mỗi lần thay dải. Tag được giữ 7 ngày.

## Đối soát

Bật ở tab **Đối soát** của từng pipeline. Sau mỗi lượt thành công (chờ 5 phút), hệ
thống đếm số dòng của ngày nghiệp vụ ở nguồn và đích. Kết quả ở tab Đối soát.
Lệch số dòng thì gửi cảnh báo tuyến **Đối soát**. Có thể chạy tay: nút Đối soát ngay.

## Cảnh báo Telegram

Cài đặt → Cấu hình hệ thống → Telegram:

1. Bot token (một bot cho mọi nhóm). Thêm bot vào các nhóm Telegram.
2. Thêm nhóm (tên, Chat ID), **Lưu**, rồi **Kiểm tra** từng nhóm. Kiểm tra gửi một
   tin thật và đánh dấu nhóm đã xác minh. Nhóm chưa xác minh không nhận tin.
   Đổi bot token thì phải kiểm tra lại.
3. Phân luồng: với mỗi loại (ETL Batch, Snapshot SSH, Thay đổi cấu trúc nguồn,
   Crawler, Đối soát, Hạ tầng), chọn nhóm nhận khi lỗi và/hoặc khi thành công.

## Sao lưu và khôi phục

**Metadata (PostgreSQL)**: worker chạy `pg_dump` 01:40 giờ VN mỗi ngày cho
`dataplatform` và `dagster_storage` vào `METADATA_BACKUP_HOST_DIR`, giữ
`METADATA_BACKUP_RETENTION` bản. Kết quả lần gần nhất: `status.json` trong thư mục đó.
Nên chép thư mục này sang máy khác (rsync/cron) và thử khôi phục mỗi tháng.

Khôi phục vào một CSDL **trống**:

```bash
docker compose --env-file .env exec postgres psql -U "$POSTGRES_USER" -d postgres -c "CREATE DATABASE dataplatform_restore"
docker compose --env-file .env exec app-worker sh -c '
  export PGHOST=postgres PGUSER="$POSTGRES_USER" PGPASSWORD="$POSTGRES_PASSWORD"
  bash /app/scripts/dr/restore_metadata.sh /backups/postgres/dataplatform-<thời điểm>.dump dataplatform_restore'
```

Dùng bản khôi phục thay bản chính: dừng stack, đổi tên CSDL (hoặc trỏ
`DATABASE_URL*` sang CSDL mới), khởi động lại. `AES_KEY` phải giữ nguyên, nếu không
mật khẩu kết nối nguồn trong bản sao lưu không giải mã được.

**Dữ liệu lake** (Iceberg trên S3) không nằm trong bản sao lưu này. Sao lưu/nhân bản
do hệ thống object store và REST catalog đảm nhiệm.

## Bảo trì tự động

| Việc | Lịch (giờ `APP_TIMEZONE`) | Trạng thái mặc định |
|---|---|---|
| Dọn lake: snapshot cũ hơn 7 ngày, tag rollback quá hạn, nhánh tạm của lượt đã xong, file mồ côi (chờ 72 giờ); file bị loại nằm cách ly 7 ngày trong `_gc_quarantine/` rồi mới xoá | 13:30 hằng ngày | Bật |
| Cắt tháng cũ còn ngày cuối tháng (`LAKE_MONTH_END_RETENTION`) | 13:00 ngày 5 | Bật (không làm gì khi biến trống) |
| Sao lưu metadata | 01:40 | Bật |
| Quét danh mục nguồn | Đặt trong Cài đặt → Quét nguồn (mặc định `CATALOG_SCHEDULE_CRON`); có hiệu lực trong 5 phút, không cần khởi động lại | Theo Cài đặt → Quét nguồn (mặc định `CATALOG_SCHEDULE_ENABLED`) |
| Dọn PostgreSQL: `query_profiles`, `audit_logs` (Chủ nhật), `notifications`, `pipeline_runs`, `query_history`, API key hết hạn | 03:30–05:15 | Bật |
| Dọn log thực thi Dagster (`logs/`, `artifacts/` quá 30 ngày prod / 7 ngày dev) | 05:30 hằng ngày | Bật |

Job dọn lake chỉ đụng các bảng do pipeline của chính nền tảng này ghi. Bảng do hệ
thống khác ghi vào cùng catalog không bị động tới.

Các job dọn PostgreSQL chạy tự động theo lịch (tạm tắt hoặc bật lại trong
Dagster UI → Automation → Schedules nếu cần). Thời gian giữ: `RETENTION_PROFILE=dev`
→ audit 30 ngày, query profile 7 ngày; `prod` (mặc định khi `ENVIRONMENT=production`)
→ audit 365 ngày, query profile 30 ngày.
Thông báo giữ 365 ngày, lượt chạy và lịch sử truy vấn 90 ngày.

## Nâng cấp

Máy có Internet (build từ mã nguồn):

```bash
cd /opt/dataplatform_ETL
git pull
docker compose --env-file .env build
docker compose --env-file .env up -d          # migration tự chạy khi API khởi động
```

Máy offline (nạp từ gói phát hành mới):

```bash
./install-offline.sh                           # nạp image phiên bản mới
# Cập nhật APP_VERSION trong .env
docker compose --env-file .env up -d --no-build
```

**Không** khởi động lại `dagster-daemon`/`dagster-webserver` khi còn lượt đang chạy
(Giám sát → Lượt chạy): lượt đó mất tiến trình điều khiển, job SeaTunnel thành job mồ côi
và bị bộ quét dừng sau đó.

## Sức khoẻ hệ thống

Giám sát → Sức khoẻ hệ thống: PostgreSQL, Redis, Dagster (daemon, sensor), StarRocks
(FE/CN còn sống), object store, cụm SeaTunnel (số member so với
`SEATUNNEL_CLUSTER_EXPECTED_MEMBERS`), nhịp tim API/worker/Dagster, bộ nhớ cgroup.
Nginx mở sẵn `/nginx-health` và `/livez` (cho Load Balancer, mọi nguồn gọi được) và
`/ready` (trạng thái từng phụ thuộc, hỗ trợ cả MinIO lẫn S3 tương thích như
SeaweedFS/Ceph). `/ready` chỉ trả lời dải IP nội bộ (127.0.0.1, 10/8, 172.16/12,
192.168/16); hệ thống giám sát phải gọi từ mạng nội bộ.

## Lỗi thường gặp

| Thông báo | Nguyên nhân / xử lý |
|---|---|
| `ORA-02391` / "đang dùng x/y luồng đọc" | Tài khoản nguồn chạm `SESSIONS_PER_USER`. Hệ thống tự chờ và gửi lại. Giảm luồng đọc của pipeline hoặc xin tăng giới hạn |
| "Không xác nhận được schema Oracle…" | Từ điển Oracle của nguồn chậm. Lượt sau tự thử lại. Nếu lặp lại, kiểm thống kê từ điển phía nguồn |
| `ORA-00028` (session bị kill) | Nguồn có cửa sổ bảo trì. Dời lịch pipeline khỏi cửa sổ đó |
| "Readiness timeout" | Cờ nguồn chưa về trong thời gian chờ. Lượt lịch kế tiếp tự lấy bù |
| Nhóm Telegram không nhận tin | Nhóm chưa bấm Kiểm tra sau khi lưu, hoặc tuyến chưa bật cho nhóm đó |
| UI báo lưu xong nhưng tải lại thấy giá trị cũ | Bộ nhớ đệm cài đặt có phiên bản trong Redis. Kiểm tra Redis còn sống |
| Test kết nối báo "Thao tác thất bại do lỗi hệ thống (mã lỗi: xxxxxxxx)" | Lỗi chưa được phân loại. Lỗi gốc nằm trong log API: `docker compose --env-file .env logs app-api \| grep xxxxxxxx` |
| Test kết nối Oracle báo `ORA-01017` / `ORA-12514` / `ORA-12541` | Lần lượt: sai tài khoản/mật khẩu; sai service name (dùng SERVICE_NAME, không phải SID); không có listener ở địa chỉ/cổng đó |
| Mọi nguồn PostgreSQL lỗi "Protocol error. Session setup failed" | Node SeaTunnel chạy image gốc còn driver openGauss. Dùng image build từ `seatunnel/Dockerfile` (DEPLOY.md mục 5) |
| `COUNT(*)` trong SQL Workspace chưa đổi sau lượt chạy | StarRocks giữ metadata Iceberg 10–60 giây. Nếu kéo dài, kiểm tra tài khoản StarRocks có quyền `REFRESH` (DEPLOY.md mục 4) |
| Giờ của cột thời gian lệch 7 tiếng | Cột PostgreSQL `timestamptz` được lưu theo UTC ở lake; ranh giới lát/cửa sổ ngày cũng tính theo UTC |

## Giới hạn đã biết

- Chuỗi migration giữ nguyên lịch sử của nền tảng gốc. Một số bảng của các chức năng
  không đóng gói (che dữ liệu, OpenMetadata) vẫn được tạo, rỗng và không dùng tới;
  bảng của CDC đã được migration 126 gỡ, của transform, chất lượng dữ liệu và
  tác vụ định danh đã được migration 127 gỡ.
  Có vài dòng cấu hình mẫu (chính sách che dữ liệu, mục `llm`) do migration cũ
  chèn vào, không có tác dụng.
- Lake chỉ ghi qua SeaTunnel và PyIceberg. Không ghi bảng Iceberg bằng StarRocks
  (`INSERT INTO iceberg_catalog...`): một số phiên bản StarRocks ghi sai cận thống kê
  cột decimal, khiến phép lọc `=` trả 0 dòng.
- Một cụm SeaTunnel có thể dùng chung giữa nhiều nền tảng. Mỗi lượt chạy chỉ dừng job
  mang tên của chính pipeline đó (`dp_pipeline_<8 ký tự đầu id>_…`).
- Chưa có máy SQL Server trong lab: nạp SQL Server chưa được chạy thử thực tế. Cột
  `datetimeoffset` có thể cần xử lý như `timestamptz` của PostgreSQL.
- Nguồn tệp và REST API chỉ nạp toàn bộ. Bản này không có đồng bộ thời gian thực (CDC).
