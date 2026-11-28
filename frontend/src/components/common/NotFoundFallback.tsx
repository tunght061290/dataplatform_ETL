// [Module 12 P0-5 2026-05-19] Shared 404 fallback for entity detail pages.
//
// Trước đây mỗi page tự handle (PipelineDetailPage: `<p>pipelines.notFound</p>`,
// các page khác không handle) → breadcrumb fallback truncate UUID 8 ký tự,
// user không biết đó là 404 hay stale state. Component này render uniform
// EmptyState + CTA quay lại danh sách.
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import { FileQuestion } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { EmptyState } from '@/components/ui/empty-state';

interface Props {
  title?: string;
  description?: string;
  backTo?: string;
  backLabel?: string;
}

export function NotFoundFallback({
  title,
  description,
  backTo,
  backLabel,
}: Props) {
  const { t } = useTranslation();
  return (
    <EmptyState
      icon={FileQuestion}
      title={title ?? t('common.notFound.title')}
      description={description ?? t('common.notFound.description')}
      action={
        backTo ? (
          <Button asChild size="sm">
            <Link to={backTo}>{backLabel ?? t('common.notFound.back')}</Link>
          </Button>
        ) : undefined
      }
    />
  );
}
