// [Module 12 P1-9 2026-05-19] Custom 404 page — replace default React Router
// Navigate-to-home fallback. NHNN bank prefer explicit "Trang không tồn tại"
// thay vì auto-redirect (user mất context page nào missing).
import { useTranslation } from 'react-i18next';
import { NotFoundFallback } from '@/components/common/NotFoundFallback';

export default function NotFoundPage() {
  const { t } = useTranslation();
  return (
    <NotFoundFallback
      backTo="/"
      backLabel={t('common.notFound.backToDashboard')}
    />
  );
}
