// Relative-time formatter hook — i18n-aware (uses i18next `_one`/`_other`
// plural suffix convention via `common.relativeTime.{justNow,minutesAgo,
// hoursAgo,daysAgo}`).
//
// Extracted from DashboardPage (Module 2 audit P1-6) so it can be reused on
// Connections list "last test ago" cell (Module 3 audit P1-10).
import { useTranslation } from 'react-i18next';

export function useFmtRelative() {
  const { t } = useTranslation();
  return (iso: string | null): string => {
    if (!iso) return '—';
    try {
      const diff = Date.now() - new Date(iso).getTime();
      const m = Math.floor(diff / 60_000);
      if (m < 1) return t('common.relativeTime.justNow');
      if (m < 60) return t('common.relativeTime.minutesAgo', { count: m });
      const h = Math.floor(m / 60);
      if (h < 24) return t('common.relativeTime.hoursAgo', { count: h });
      const d = Math.floor(h / 24);
      return t('common.relativeTime.daysAgo', { count: d });
    } catch {
      return iso;
    }
  };
}
