import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { ImagePlus, Loader2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { useUploadBrandingAsset } from '@/hooks/useSettings';
import { toastApiError } from '@/lib/apiError';

interface Props {
  // 'logo' max 1MB png/jpg/svg/webp; 'favicon' max 256KB ico/png/svg
  kind: 'logo' | 'favicon';
  label: string;
  value: string;
  onChange: (url: string) => void;
}

const ACCEPT: Record<Props['kind'], string> = {
  logo: 'image/png,image/jpeg,image/svg+xml,image/webp',
  favicon: 'image/x-icon,image/vnd.microsoft.icon,image/png,image/svg+xml',
};

// Đợt 2 #5b — input file + preview + URL paste fallback. Khi user pick file,
// upload thẳng tới MinIO qua BE và auto-fill URL field. Vẫn cho admin paste
// URL ngoài (vd CDN nội bộ) — không bắt buộc upload.
export default function BrandingAssetUpload({
  kind,
  label,
  value,
  onChange,
}: Props) {
  const { t } = useTranslation();
  const inputRef = useRef<HTMLInputElement>(null);
  const upload = useUploadBrandingAsset(kind);
  const [previewError, setPreviewError] = useState(false);

  const onPick = () => inputRef.current?.click();

  const onFile = async (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    e.target.value = ''; // reset để chọn cùng file lại được
    if (!file) return;
    try {
      const res = await upload.mutateAsync(file);
      onChange(res.url);
      setPreviewError(false);
      toast.success(t('settings.system.uploadOk', 'Đã tải lên'));
    } catch (err: unknown) {
      toastApiError(err, t('settings.system.uploadFailed', 'Tải lên thất bại'));
    }
  };

  return (
    <div className="space-y-1">
      <Label>{label}</Label>
      <div className="flex items-start gap-3">
        {/* Preview thumbnail — chỉ hiện khi có URL hợp lệ. SVG/png/ico đều
            render được bằng <img> native. */}
        {value && !previewError ? (
          <img
            src={value}
            alt={label}
            className={
              kind === 'favicon'
                ? 'h-9 w-9 rounded border bg-muted/30 object-contain p-1'
                : 'h-12 w-24 rounded border bg-muted/30 object-contain p-1'
            }
            onError={() => setPreviewError(true)}
          />
        ) : (
          <div
            className={
              (kind === 'favicon' ? 'h-9 w-9' : 'h-12 w-24') +
              ' flex items-center justify-center rounded border border-dashed bg-muted/20 text-muted-foreground'
            }
          >
            <ImagePlus className="h-4 w-4" />
          </div>
        )}
        <div className="flex-1 space-y-2">
          <Input
            value={value || ''}
            onChange={(e) => {
              onChange(e.target.value);
              setPreviewError(false);
            }}
            placeholder="https://..."
          />
          <div className="flex items-center gap-2">
            <input
              ref={inputRef}
              type="file"
              accept={ACCEPT[kind]}
              hidden
              onChange={onFile}
            />
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={onPick}
              disabled={upload.isPending}
            >
              {upload.isPending ? (
                <Loader2 className="mr-2 h-3.5 w-3.5 animate-spin" />
              ) : (
                <ImagePlus className="mr-2 h-3.5 w-3.5" />
              )}
              {t('settings.system.uploadAsset', 'Tải file lên')}
            </Button>
            <span className="text-xs text-muted-foreground">
              {kind === 'logo'
                ? t('settings.system.assetHintLogo', 'PNG/JPG/SVG/WEBP — tối đa 1MB')
                : t('settings.system.assetHintFavicon', 'ICO/PNG/SVG — tối đa 256KB')}
            </span>
          </div>
        </div>
      </div>
    </div>
  );
}
