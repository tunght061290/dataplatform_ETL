import { useState } from 'react';
import { Check, Copy } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import { cn, safeClipboardWrite } from '@/lib/utils';

export interface CopyButtonProps {
  value: string;
  /** Tooltip text shown via aria-label / title. */
  label?: string;
  /** Toast text shown on success (silent if omitted). */
  successToast?: string;
  className?: string;
  size?: 'xs' | 'sm';
}

// 2026-05-18: dropped `showOnHover` prop — discoverability > minimalism.
// Action buttons (copy, edit, delete) phải nhìn thấy ngay, hover-reveal
// làm user không biết chức năng tồn tại.
export function CopyButton({
  value,
  label,
  successToast,
  className,
  size = 'xs',
}: CopyButtonProps) {
  const { t } = useTranslation();
  const [copied, setCopied] = useState(false);

  const handleClick = async (e: React.MouseEvent) => {
    e.stopPropagation();
    e.preventDefault();
    const ok = await safeClipboardWrite(value);
    if (ok) {
      setCopied(true);
      if (successToast) toast.success(successToast);
      window.setTimeout(() => setCopied(false), 1400);
    } else {
      toast.error(t('common.copyFailed', 'Không copy được — trình duyệt chặn clipboard trên HTTP'));
    }
  };

  const Icon = copied ? Check : Copy;
  const iconCls = size === 'xs' ? 'h-3 w-3' : 'h-3.5 w-3.5';
  // ≥24px hit area (WCAG 2.2 target size); the icon stays small.
  const btnCls = size === 'xs' ? 'h-6 w-6 p-0' : 'h-7 w-7 p-0';

  return (
    <Button
      type="button"
      variant="ghost"
      size="icon"
      onClick={handleClick}
      aria-label={label ?? t('common.copy', 'Sao chép')}
      title={label ?? t('common.copy', 'Sao chép')}
      className={cn(
        btnCls,
        copied && 'text-success',
        className,
      )}
    >
      <Icon className={iconCls} />
    </Button>
  );
}
