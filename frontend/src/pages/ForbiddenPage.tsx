// Shown when a signed-in user opens a page their role cannot use. It used to
// redirect silently to "/" — the user lost the link and never learned why.
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import { ShieldAlert } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';

export default function ForbiddenPage() {
  const { t } = useTranslation();
  return (
    <EmptyState
      icon={ShieldAlert}
      title={t('common.forbidden.title', 'Bạn chưa có quyền mở trang này')}
      description={t(
        'common.forbidden.description',
        'Vai trò hiện tại của bạn không dùng được trang này. Nếu cần, hãy đề nghị quản trị viên cấp thêm quyền.',
      )}
      action={(
        <Button asChild size="sm">
          <Link to="/">{t('common.notFound.backToDashboard')}</Link>
        </Button>
      )}
    />
  );
}
