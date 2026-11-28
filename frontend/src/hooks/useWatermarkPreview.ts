import { useEffect, useState } from 'react';
import api from '@/lib/api';
import { extractApiError } from '@/lib/apiError';

// [2026-06-23] Live preview cho watermark_initial động — user gõ biểu thức
// Jinja `{{ run_date_offset(-1, fmt='yyyymmdd') }}`, FE gọi BE resolve với
// run_date=today để hiện giá trị thật. Debounce 250ms. Literal trả luôn
// is_dynamic=false → caller bỏ qua dòng helper.
export interface WatermarkPreview {
  is_dynamic: boolean;
  resolved: string | null;
  error: string | null;
}

export function useWatermarkPreview(expression: string): {
  preview: WatermarkPreview | null;
  isLoading: boolean;
} {
  const [preview, setPreview] = useState<WatermarkPreview | null>(null);
  const [isLoading, setIsLoading] = useState(false);

  useEffect(() => {
    const trimmed = (expression ?? '').trim();
    if (!trimmed || !(trimmed.includes('{{') || trimmed.includes('{%'))) {
      setPreview(null);
      return;
    }
    const ctrl = new AbortController();
    const t = setTimeout(async () => {
      setIsLoading(true);
      try {
        const { data } = await api.post<WatermarkPreview>(
          '/pipelines/preview-watermark',
          { expression: trimmed },
          { signal: ctrl.signal },
        );
        setPreview(data);
      } catch (e: unknown) {
        if (ctrl.signal.aborted) return;
        setPreview({
          is_dynamic: true,
          resolved: null,
          error: extractApiError(e, 'Preview failed'),
        });
      } finally {
        if (!ctrl.signal.aborted) setIsLoading(false);
      }
    }, 250);
    return () => {
      clearTimeout(t);
      ctrl.abort();
    };
  }, [expression]);

  return { preview, isLoading };
}
