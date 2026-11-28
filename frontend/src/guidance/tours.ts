// [Guidance 2026-05-31] Danh mục tour hướng dẫn — DỮ LIỆU thuần Việt.
// Mỗi tour = chuỗi bước; target là CSS selector (ưu tiên [data-tour="..."]
// để bền khi refactor; tour tổng quan dùng href sidebar có sẵn).
// Thêm tour mới = thêm 1 object vào TOURS, không đụng engine.

export type TourPlacement =
  | 'top'
  | 'bottom'
  | 'left'
  | 'right'
  | 'center'
  | 'auto';

export interface TourStep {
  /** CSS selector của phần tử cần highlight. 'center' = hộp giữa màn hình. */
  target: string;
  title: string;
  body: string;
  placement?: TourPlacement;
  /** Nếu set, bước này cần điều hướng tới route trước khi hiện. */
  route?: string;
}

export interface Tour {
  id: string;
  /** Tên hiển thị trong menu "?". */
  label: string;
  description: string;
  /** Route mà tour này thuộc về (để menu "?" gợi ý đúng tour trang hiện tại).
   *  Khớp theo tiền tố pathname. '*' = tour toàn cục. */
  route: string;
  steps: TourStep[];
}

export const TOURS: Tour[] = [
  // ─── Tour tổng quan giao diện (toàn cục) ───────────────────────────────
  {
    id: 'welcome',
    label: 'Giới thiệu tổng quan',
    description: 'Đi nhanh qua toàn bộ menu & các khu vực chính của nền tảng.',
    route: '*',
    steps: [
      {
        target: 'center',
        title: '👋 Chào mừng đến Data Platform',
        body: 'Đây là nền tảng dữ liệu giúp bạn: nạp dữ liệu từ nhiều nguồn → biến đổi → quản trị chất lượng & lineage → giám sát. Mình đi nhanh 1 vòng nhé (khoảng 1 phút). Bấm "Tiếp" để bắt đầu.',
        placement: 'center',
      },
      {
        target: 'a[href="/connections"]',
        title: 'Kết nối nguồn',
        body: 'Khai báo nguồn dữ liệu (Oracle, PostgreSQL, MySQL, SQL Server, tệp/S3…). Mọi pipeline đều bắt đầu từ một kết nối ở đây.',
        placement: 'right',
      },
      {
        target: 'a[href="/pipelines"]',
        title: 'Pipeline — nạp dữ liệu',
        body: 'Tạo luồng nạp dữ liệu Batch theo lịch: đầy đủ, nạp bù theo kỳ, nạp tệp qua SSH/SFTP. Đây là nơi dữ liệu chảy từ nguồn vào lakehouse.',
        placement: 'right',
      },
      {
        target: 'a[href="/monitoring"]',
        title: 'Giám sát',
        body: 'Theo dõi pipeline thành công/lỗi, sức khỏe hệ thống và các cảnh báo đang hoạt động.',
        placement: 'right',
      },
      {
        target: 'a[href="/settings"]',
        title: 'Cài đặt',
        body: 'Cấu hình SMTP/Telegram (nhận cảnh báo), người dùng & phân quyền, thương hiệu. Khu vực quản trị hệ thống.',
        placement: 'right',
      },
      {
        target: '[data-tour="help-button"]',
        title: 'Cần trợ giúp? Bấm vào đây',
        body: 'Ở mọi trang, bấm nút ? này để xem hướng dẫn riêng của trang đó hoặc xem lại vòng giới thiệu này. Chúc bạn dùng vui!',
        placement: 'bottom',
      },
    ],
  },

  // ─── Tour trang Pipeline ───────────────────────────────────────────────
  {
    id: 'pipelines',
    label: 'Hướng dẫn trang Pipeline',
    description: 'Cách tạo pipeline Batch / CDC và theo dõi chạy.',
    route: '/pipelines',
    steps: [
      {
        target: '[data-tour="pipeline-tabs"]',
        title: 'Hai loại pipeline',
        body: 'Batch = nạp theo lịch (full/incremental). CDC = bắt thay đổi real-time từ nguồn (binlog/WAL). Đối soát = kiểm tra khớp số liệu nguồn ↔ đích.',
        placement: 'bottom',
      },
      {
        target: '[data-tour="pipeline-new"]',
        title: 'Tạo pipeline mới',
        body: 'Bấm đây để mở wizard: chọn nguồn → chọn bảng → cấu hình schema → chế độ đồng bộ → đặt lịch. Mỗi bước có gợi ý sẵn.',
        placement: 'left',
      },
      {
        target: 'center',
        title: 'Danh sách & trạng thái',
        body: 'Mỗi dòng là một pipeline: trạng thái (Đang hoạt động / Lỗi / Tạm dừng) và lần chạy kế tiếp. Bấm vào dòng để xem chi tiết, lịch sử chạy, log lỗi và nút "Chạy ngay".',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Mẹo vận hành nguồn',
        body: 'Với nguồn lớn (Oracle ngân hàng): ưu tiên Incremental theo watermark thay vì Full để giảm tải nguồn; tránh refresh/crawl liên tục. Pipeline lỗi sẽ sinh cảnh báo ở trang Giám sát + Thông báo.',
        placement: 'center',
      },
    ],
  },

  // ─── Tour trang Kết nối ────────────────────────────────────────────────
  {
    id: 'connections',
    label: 'Hướng dẫn trang Kết nối',
    description: 'Khai báo & kiểm tra nguồn dữ liệu.',
    route: '/connections',
    steps: [
      {
        target: '[data-tour="connections-status"]',
        title: 'Tình trạng kết nối',
        body: 'Tổng quan số nguồn Khỏe / Lỗi / Chưa test. Bấm vào từng thẻ để lọc nhanh danh sách bên dưới.',
        placement: 'bottom',
      },
      {
        target: '[data-tour="connections-new"]',
        title: 'Tạo kết nối mới',
        body: 'Chọn template (Oracle, SQL Server, MySQL, PostgreSQL, S3, SSH/SFTP…), điền host/cổng/tài khoản, bấm "Test" để kiểm tra thật, rồi "Lưu". Mật khẩu được mã hóa AES‑256‑GCM.',
        placement: 'left',
      },
      {
        target: 'center',
        title: 'Test trước khi lưu & bảo mật',
        body: 'Luôn bấm "Test kết nối" trước khi lưu — hệ thống thử kết nối THẬT tới nguồn. Mật khẩu lưu mã hóa AES‑256‑GCM, không hiển thị lại. Sau khi lưu, kết nối này dùng được ở Pipeline (nạp dữ liệu) và crawl Catalog.',
        placement: 'center',
      },
    ],
  },

  // ─── Tour trang Giám sát ───────────────────────────────────────────────
  {
    id: 'monitoring',
    label: 'Hướng dẫn Giám sát',
    description: 'Theo dõi pipeline, sức khỏe, cảnh báo.',
    route: '/monitoring',
    steps: [
      {
        target: '[data-tour="monitoring-tabs"]',
        title: 'Các khu vực giám sát',
        body: 'Overview (KPI 24h), Pipelines & Runs (trạng thái chạy), Alerts (cảnh báo + quy tắc), System health (CPU/RAM/đĩa), Storage (dung lượng kho theo lớp).',
        placement: 'bottom',
      },
      {
        target: 'center',
        title: 'Khi nào dùng khu vực nào',
        body: 'Pipeline báo lỗi → tab Pipelines & Runs xem log. Hệ thống có khỏe không → System health (CPU/RAM/đĩa). Sợ đầy kho → Storage (dung lượng theo lớp raw/mart). Cấu hình ai nhận cảnh báo → tab Alerts + trang Cài đặt.',
        placement: 'center',
      },
    ],
  },

  // ─── Tour trang Cài đặt ────────────────────────────────────────────────
  {
    id: 'settings',
    label: 'Hướng dẫn Cài đặt',
    description: 'SMTP, Telegram, người dùng…',
    route: '/settings',
    steps: [
      {
        target: '[data-tour="settings-nav"]',
        title: 'Khu vực cài đặt',
        body: 'Tài khoản (hồ sơ, thông báo, API keys) và Quản trị (người dùng, phân quyền, Cấu hình hệ thống). Vào "Cấu hình hệ thống" để đặt SMTP/Telegram (cảnh báo).',
        placement: 'right',
      },
      {
        target: 'center',
        title: 'Việc quản trị quan trọng',
        body: 'Trong "Cấu hình hệ thống": đặt SMTP + Telegram để nhận cảnh báo (thêm nhóm, Lưu, rồi Kiểm tra từng nhóm). Trong "Người dùng/Phân quyền": tạo tài khoản và gán vai trò (admin/de/da/business/viewer).',
        placement: 'center',
      },
    ],
  },

  // ─── Trang chủ (Dashboard) ─────────────────────────────────────────────
  {
    id: 'dashboard',
    label: 'Hướng dẫn Trang chủ',
    description: 'Đọc nhanh sức khỏe nền tảng & lối tắt công việc.',
    route: '/',
    steps: [
      {
        target: 'center',
        title: '🏠 Trang chủ',
        body: 'Đây là nơi tổng hợp nhanh tình hình nền tảng để bắt đầu ngày làm việc: pipeline đang chạy/lỗi, điểm chất lượng dữ liệu (DQ), cảnh báo mới và các tài sản dữ liệu nổi bật.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Các thẻ chỉ số',
        body: 'Mỗi thẻ là một chỉ số (KPI): số pipeline, điểm DQ trung bình, cảnh báo đang mở, dung lượng kho. Bấm vào thẻ để đi thẳng tới trang chi tiết tương ứng.',
        placement: 'center',
      },
      {
        target: '[data-tour="help-button"]',
        title: 'Cần trợ giúp ở bất kỳ đâu',
        body: 'Mọi trang đều có nút ? này (và 💡 cạnh tiêu đề). Bấm để xem hướng dẫn trực quan của trang đó. Mẹo: nhấn Ctrl/Cmd + K để mở Bảng lệnh tìm mọi thứ.',
        placement: 'bottom',
      },
    ],
  },

  // ─── SQL Workspace ─────────────────────────────────────────────────────
  {
    id: 'workspace',
    label: 'Hướng dẫn SQL Workspace',
    description: 'Viết & chạy SQL trực tiếp lên kho dữ liệu.',
    route: '/workspace',
    steps: [
      {
        target: 'center',
        title: '🧪 SQL Workspace',
        body: 'Nơi chạy truy vấn SQL tùy ý lên kho (mart ở StarRocks + vùng raw ở Iceberg) — kiểu Snowflake Snowsight. Dùng để khám phá dữ liệu, kiểm thử nhanh trước khi tạo model biến đổi.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Bố cục màn hình',
        body: 'Cột trái: My Workspace (file .sql đã lưu) + Schema Explorer (cây bảng/cột — bấm để chèn vào câu lệnh). Phải: trình soạn SQL ở trên, kết quả ở dưới. Nút Run (Ctrl/Cmd+Enter) để chạy, Format để căn chỉnh, Save để lưu.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Lịch sử truy vấn',
        body: 'Góc phải toolbar: biểu tượng Lịch sử (xem/chạy lại truy vấn cũ). Lưu ý: truy vấn nặng có thể chậm — tránh chạy lặp liên tục lên bảng lớn.',
        placement: 'center',
      },
    ],
  },

  // ─── Thông báo ─────────────────────────────────────────────────────────
  {
    id: 'notifications',
    label: 'Hướng dẫn Thông báo',
    description: 'Hộp thư sự kiện hệ thống & cách quản lý.',
    route: '/notifications',
    steps: [
      {
        target: 'center',
        title: '🔔 Hộp thư thông báo',
        body: 'Tập hợp mọi sự kiện liên quan tới bạn: pipeline lỗi, rule chất lượng vi phạm, có bảng mới ở nguồn, yêu cầu cần duyệt… Chuông ở thanh trên cùng hiện số chưa đọc.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Quản lý thông báo',
        body: 'Bấm một dòng để mở chi tiết (và đi tới đối tượng liên quan). Dùng "Đánh dấu tất cả đã đọc" để dọn hộp thư. Bạn chọn loại thông báo muốn nhận trong Cài đặt → Tài khoản → Thông báo.',
        placement: 'center',
      },
    ],
  },

  // ─── Ma trận đăng ký thông báo ─────────────────────────────────────────
  {
    id: 'subscription-matrix',
    label: 'Hướng dẫn Ma trận thông báo',
    description: 'Ai nhận loại thông báo nào.',
    route: '/admin/notifications/matrix',
    steps: [
      {
        target: 'center',
        title: '📨 Ma trận đăng ký thông báo',
        body: 'Bảng cấu hình tập trung: hàng là loại sự kiện (pipeline lỗi, DQ vi phạm…), cột là vai trò/kênh (email, Telegram, in-app). Tích ô để bật ai-nhận-gì cho toàn hệ thống.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Lưu thay đổi',
        body: 'Sửa các ô rồi bấm "Lưu" (nút hiện số thay đổi đang chờ). Đây là mặc định cấp tổ chức; mỗi người vẫn có thể tinh chỉnh riêng trong Cài đặt cá nhân.',
        placement: 'center',
      },
    ],
  },

  // ─── Nhật ký kiểm toán ─────────────────────────────────────────────────
  {
    id: 'audit',
    label: 'Hướng dẫn Nhật ký kiểm toán',
    description: 'Tra cứu mọi thao tác trên hệ thống.',
    route: '/admin/audit/logs',
    steps: [
      {
        target: 'center',
        title: '📜 Nhật ký kiểm toán',
        body: 'Ghi lại bất biến mọi hành động quan trọng: ai đăng nhập, tạo/sửa/xóa kết nối-pipeline-rule, duyệt yêu cầu, đổi quyền… Phục vụ điều tra sự cố và tuân thủ ngân hàng.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Lọc & xuất',
        body: 'Lọc theo người dùng, hành động, đối tượng, khoảng thời gian. Bấm "Xuất CSV" để lấy bằng chứng phục vụ kiểm toán. Bản ghi chỉ-đọc, không sửa được.',
        placement: 'center',
      },
    ],
  },

  // ─── Báo cáo tuân thủ ──────────────────────────────────────────────────
  {
    id: 'compliance',
    label: 'Hướng dẫn Báo cáo tuân thủ',
    description: 'Tổng hợp số liệu phục vụ kiểm toán.',
    route: '/settings',
    steps: [
      {
        target: 'center',
        title: '🧾 Báo cáo tuân thủ',
        body: 'Tổng hợp số liệu kiểm soát trong một kỳ: số lần truy cập dữ liệu PII, thay đổi quyền, vi phạm chất lượng, hoạt động phê duyệt… để nộp cho bộ phận tuân thủ/kiểm toán.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Chọn kỳ & tạo',
        body: 'Chọn khoảng thời gian (từ ngày → đến ngày) rồi xem báo cáo tổng hợp. Dữ liệu lấy từ Nhật ký kiểm toán + Lịch sử truy cập nên luôn khớp với bằng chứng gốc.',
        placement: 'center',
      },
    ],
  },

  // ─── Lịch sử truy vấn (toàn hệ thống) ──────────────────────────────────
  {
    id: 'query-history',
    label: 'Hướng dẫn Lịch sử truy vấn',
    description: 'Ai đã chạy truy vấn nào trên kho.',
    route: '/admin/queries/history',
    steps: [
      {
        target: 'center',
        title: '🕘 Lịch sử truy vấn toàn hệ thống',
        body: 'Danh sách mọi câu SQL đã chạy qua SQL Workspace: ai chạy, câu lệnh, thời lượng, số dòng, thành công/lỗi. Giúp giám sát tải, phát hiện truy vấn nặng và điều tra.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Lọc & xem chi tiết',
        body: 'Lọc theo người dùng, trạng thái, thời gian. Bấm một dòng để xem toàn văn câu lệnh và thông số chạy. Hữu ích khi DBA nguồn báo tải cao — truy ngược ai gây ra.',
        placement: 'center',
      },
    ],
  },

  // ─── Lịch sử truy cập (cấp bảng) ───────────────────────────────────────
  {
    id: 'access-history',
    label: 'Hướng dẫn Lịch sử truy cập',
    description: 'Ai đã đọc bảng nào, khi nào.',
    route: '/admin/access-history',
    steps: [
      {
        target: 'center',
        title: '👁️ Lịch sử truy cập dữ liệu',
        body: 'Ghi lại việc ĐỌC dữ liệu ở cấp bảng: ai truy cập bảng nào, lúc nào. Đặc biệt quan trọng với bảng chứa PII — phục vụ tuân thủ và điều tra rò rỉ.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Lọc theo bảng/người dùng',
        body: 'Lọc để trả lời nhanh "ai đã xem bảng khách hàng tháng qua?". Kết hợp với Báo cáo tuân thủ để chứng minh kiểm soát truy cập với kiểm toán.',
        placement: 'center',
      },
    ],
  },

  // ─── Batch Planner State (EWMA + Adaptive DOP) ────────────────────────
  {
    id: 'batch-planner-state',
    label: 'Hướng dẫn Batch Planner',
    description: 'Theo dõi EWMA throughput + adaptive DOP per-table.',
    route: '/admin/batch-planner-state',
    steps: [
      {
        target: 'center',
        title: '⚙️ Batch planner state',
        body: 'Trang chỉ-đọc cho ops: xem bộ điều khiển batch đang tự học tốc độ throughput từng bảng nguồn (EWMA) và tự điều chỉnh độ song song (DOP 1→2→4) sau mỗi lần chạy thành công.',
        placement: 'center',
      },
      {
        target: 'center',
        title: 'Đọc phân bổ DOP',
        body: 'Badge "DOP=1/2/4: N" cho biết controller đang cho song song đến mức nào. Nếu 100% ở DOP=1 dù chạy lâu → kiểm tra cột Healthy (< 3 nghĩa gần đây có lỗi/chậm) hoặc cột Samples (< 5 chưa đủ để EWMA hội tụ).',
        placement: 'center',
      },
    ],
  },

];


/** Tìm tour theo id. */
export function getTour(id: string): Tour | undefined {
  return TOURS.find((t) => t.id === id);
}

/**
 * Route của tour có khớp `pathname` không. Khớp theo đoạn đường dẫn, không
 * theo tiền tố chuỗi: `'/'` chỉ khớp đúng trang chủ (trước đây `'/'` khớp mọi
 * trang nên tour Trang chủ hiện ở khắp nơi), `/pipelines` khớp
 * `/pipelines/123` nhưng không khớp `/pipelines-old`.
 */
export function matchesRoute(route: string, pathname: string): boolean {
  if (route === '*') return true;
  if (route === '/') return pathname === '/' || pathname === '';
  const base = route.replace(/\/+$/, '');
  return pathname === base || pathname.startsWith(`${base}/`);
}

/** Các tour áp dụng cho route hiện tại + tour toàn cục. */
export function toursForRoute(pathname: string): Tour[] {
  return TOURS.filter((t) => matchesRoute(t.route, pathname));
}

/** Tour ưu tiên của trang hiện tại (tour cụ thể nhất, không phải toàn cục). */
export function primaryTourForRoute(pathname: string): Tour | undefined {
  const specific = TOURS.filter(
    (t) => t.route !== '*' && matchesRoute(t.route, pathname),
  ).sort((a, b) => b.route.length - a.route.length);
  return specific[0];
}
