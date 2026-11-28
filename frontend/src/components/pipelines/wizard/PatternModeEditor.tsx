import { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { X } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useCatalogSchemas, usePreviewPattern } from '@/hooks/useCatalog';
import type { CatalogPatternPreview } from '@/types/catalog';
import type { SourceSelector } from '@/types/pipeline';

interface Props {
  connectionId: string;
  selector: SourceSelector;
  setSelector: React.Dispatch<React.SetStateAction<SourceSelector>>;
}

// [D-033] Pattern mode editor — schema dropdown + glob input + excludes +
// debounced live preview qua `preview-pattern` endpoint (cache-only, no
// source DB lock). Pattern grammar: `*` → `%`, `?` → `_`.
export default function PatternModeEditor({ connectionId, selector, setSelector }: Props) {
  const { t } = useTranslation();
  const { data: schemasRes } = useCatalogSchemas(connectionId || undefined);
  const preview = usePreviewPattern();
  const [excludeDraft, setExcludeDraft] = useState('');
  const [debounced, setDebounced] = useState<{ schema: string; pattern: string; exclude: string[] }>({
    schema: '',
    pattern: '',
    exclude: [],
  });

  const schemas = useMemo(() => schemasRes?.schemas ?? [], [schemasRes]);
  const schemaName = selector.schema_name ?? '';
  const pattern = selector.pattern ?? '';
  const excludes = selector.exclude ?? [];
  // Compare by content: `?? []` is a new array every render, so depending on
  // it re-ran the debounce (and the preview request) every 300 ms forever.
  const excludeKey = excludes.map((x) => x.trim()).filter(Boolean).join('\u0000');

  // Debounce preview 300ms after user stops typing (avoid spam-firing).
  useEffect(() => {
    if (!connectionId) return;
    const timer = setTimeout(() => {
      setDebounced({
        schema: schemaName.trim(),
        pattern: pattern.trim(),
        exclude: excludeKey ? excludeKey.split('\u0000') : [],
      });
    }, 300);
    return () => clearTimeout(timer);
  }, [connectionId, schemaName, pattern, excludeKey]);

  const debouncedExcludeKey = debounced.exclude.join('\u0000');
  useEffect(() => {
    if (!connectionId || !debounced.schema || !debounced.pattern) return;
    preview.mutate({
      connectionId,
      payload: {
        schema_name: debounced.schema,
        pattern: debounced.pattern,
        exclude: debounced.exclude,
      },
    });
    // mutate captured stably; deps only on debounced + connection.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [connectionId, debounced.schema, debounced.pattern, debouncedExcludeKey]);

  const addExclude = () => {
    const raw = excludeDraft.trim();
    if (!raw) return;
    const tokens = raw
      .split(',')
      .map((x) => x.trim())
      .filter((x) => x && !excludes.includes(x));
    if (tokens.length === 0) {
      setExcludeDraft('');
      return;
    }
    setSelector((s) => ({ ...s, exclude: [...(s.exclude ?? []), ...tokens] }));
    setExcludeDraft('');
  };

  const removeExclude = (item: string) => {
    setSelector((s) => ({
      ...s,
      exclude: (s.exclude ?? []).filter((x) => x !== item),
    }));
  };

  const result: CatalogPatternPreview | undefined = preview.data;

  return (
    <div className="space-y-3 rounded-md border p-3">
      <p className="text-xs text-muted-foreground">{t('pipelines.pattern.editorHint')}</p>

      <div className="grid grid-cols-2 gap-3">
        <div>
          <Label>{t('pipelines.pattern.schemaLabel')} *</Label>
          <Select
            value={schemaName || undefined}
            onValueChange={(v) => setSelector((s) => ({ ...s, schema_name: v }))}
            disabled={!connectionId || schemas.length === 0}
          >
            <SelectTrigger>
              <SelectValue
                placeholder={
                  !connectionId
                    ? t('pipelines.pattern.pickConnectionFirst')
                    : schemas.length === 0
                      ? t('pipelines.pattern.noSchemas')
                      : t('pipelines.pattern.selectSchema')
                }
              />
            </SelectTrigger>
            <SelectContent>
              {schemas.map((s) => (
                <SelectItem key={s} value={s}>
                  {s}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div>
          <Label>{t('pipelines.pattern.patternLabel')} *</Label>
          <Input
            placeholder="fact_*"
            value={pattern}
            onChange={(e) => setSelector((s) => ({ ...s, pattern: e.target.value }))}
          />
        </div>
      </div>

      <div>
        <Label>{t('pipelines.pattern.excludeLabel')}</Label>
        <div className="flex gap-2 mt-1">
          <Input
            placeholder="fact_tmp, fact_staging"
            value={excludeDraft}
            onChange={(e) => setExcludeDraft(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                e.preventDefault();
                addExclude();
              }
            }}
          />
          <Button type="button" variant="outline" size="sm" onClick={addExclude}>
            {t('catalog.filter.add')}
          </Button>
        </div>
        {excludes.length > 0 && (
          <div className="flex flex-wrap gap-1 pt-2">
            {excludes.map((p) => (
              <Badge key={p} variant="secondary" className="gap-1">
                <span className="font-mono">{p}</span>
                <button
                  type="button"
                  onClick={() => removeExclude(p)}
                  className="hover:text-destructive"
                  aria-label={t('common.delete')}
                >
                  <X className="h-3 w-3" />
                </button>
              </Badge>
            ))}
          </div>
        )}
      </div>

      {/* Live preview block */}
      <div className="rounded border bg-muted/30 p-2 text-xs">
        {!connectionId || !schemaName || !pattern ? (
          <p className="text-muted-foreground">{t('pipelines.pattern.previewIdle')}</p>
        ) : preview.isPending ? (
          <p className="text-muted-foreground">{t('pipelines.pattern.previewLoading')}</p>
        ) : preview.isError ? (
          <p className="text-destructive">
            {t('pipelines.pattern.previewError')}
          </p>
        ) : result ? (
          <div className="space-y-1">
            <p className="font-medium">
              {t('pipelines.pattern.previewCount', { n: result.matched_count })}
            </p>
            {result.matched_count === 0 ? (
              <p className="text-muted-foreground">
                {t('pipelines.pattern.previewEmpty')}
              </p>
            ) : (
              <p className="font-mono text-muted-foreground">
                {result.matched_samples.slice(0, 8).join(', ')}
                {result.matched_count > result.matched_samples.length ? ' …' : ''}
              </p>
            )}
          </div>
        ) : (
          <p className="text-muted-foreground">{t('pipelines.pattern.previewIdle')}</p>
        )}
      </div>
    </div>
  );
}
