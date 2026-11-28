// Settings → Audit tab — 2 sub-tabs: System log + Data access (2026-06-12)
//
// Merge của AuditLogPage (audit log hệ thống) và AccessHistoryPage (lịch sử
// truy cập dữ liệu cấp bảng). Cả 2 cùng theme điều tra/forensic, không cần
// 2 entry sidebar rời. URL state lưu ở ?sub=system|access; default = system.
import { useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import AuditLogPage from '@/pages/admin/AuditLogPage';
import AccessHistoryPage from '@/pages/admin/AccessHistoryPage';
import ComplianceReportsPage from '@/pages/admin/ComplianceReportsPage';
import QueryHistoryPage from '@/pages/admin/QueryHistoryPage';

// Compliance reports and the account-wide query history existed as routes
// (/admin/audit/reports, /admin/queries/history) with no link anywhere —
// they belong here with the other forensic views.
type Sub = 'system' | 'access' | 'queries' | 'reports';
const SUBS: Sub[] = ['system', 'access', 'queries', 'reports'];

export default function AuditTab() {
  const { t } = useTranslation();
  const [searchParams, setSearchParams] = useSearchParams();
  const raw = searchParams.get('sub') ?? 'system';
  const sub: Sub = (SUBS as string[]).includes(raw) ? (raw as Sub) : 'system';

  const setSub = (next: Sub) => {
    const p = new URLSearchParams(searchParams);
    p.set('sub', next);
    setSearchParams(p, { replace: true });
  };

  const subs: { key: Sub; label: string }[] = [
    { key: 'system', label: t('settings.auditSub.system', 'Nhật ký hệ thống') },
    { key: 'access', label: t('settings.auditSub.access', 'Truy cập dữ liệu') },
    { key: 'queries', label: t('settings.auditSub.queries', 'Lịch sử truy vấn') },
    { key: 'reports', label: t('settings.auditSub.reports', 'Báo cáo tuân thủ') },
  ];

  return (
    <div className="space-y-4">
      <div role="tablist" aria-label={t('settings.nav.audit')} className="flex gap-1 overflow-x-auto border-b">
        {subs.map((s) => (
          <button
            key={s.key}
            role="tab"
            aria-selected={sub === s.key}
            type="button"
            onClick={() => setSub(s.key)}
            className={cn(
              'px-3 py-2 text-sm rounded-t-md transition-colors -mb-px border-b-2',
              sub === s.key
                ? 'border-primary text-foreground font-medium'
                : 'border-transparent text-muted-foreground hover:text-foreground',
            )}
          >
            {s.label}
          </button>
        ))}
      </div>
      {sub === 'system' && <AuditLogPage />}
      {sub === 'access' && <AccessHistoryPage />}
      {sub === 'queries' && <QueryHistoryPage />}
      {sub === 'reports' && <ComplianceReportsPage />}
    </div>
  );
}
