import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { toast } from 'sonner';
import { Loader2, SearchCheck } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { useLookupCatalogObject } from '@/hooks/useCatalog';
import { toastApiError } from '@/lib/apiError';
import type { SourceTableCache } from '@/types/catalog';

interface Props {
  connectionId: string;
  onFound: (row: SourceTableCache) => void;
}

// SCHEMA.NAME, either part optionally double-quoted (Oracle exact case).
const NAME_RE = /^\s*("[^"]+"|[^."\s]+)\s*\.\s*("[^"]+"|[^."\s]+)\s*$/;

// [D-127] Heavy Oracle sources are crawled once a night, so an object created
// after the crawl is missing from the cached picker. This reads exactly that
// one object from the source dictionary (bounded, seconds) and caches it.
export default function SourceObjectLookup({ connectionId, onFound }: Props) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const [value, setValue] = useState('');
  const lookup = useLookupCatalogObject(connectionId);

  const submit = async () => {
    const m = NAME_RE.exec(value);
    if (!m) {
      toast.error(t('catalog.lookup.badFormat'));
      return;
    }
    try {
      const res = await lookup.mutateAsync({ schema_name: m[1], object_name: m[2] });
      const name = `${res.item.schema_name}.${res.item.table_name}`;
      const isView = res.item.object_type === 'VIEW';
      toast.success(t(isView ? 'catalog.lookup.foundView' : 'catalog.lookup.found', { name }), {
        description: res.outside_crawl_scope ? t('catalog.lookup.outsideScope') : undefined,
      });
      setValue('');
      onFound(res.item);
    } catch (e: unknown) {
      toastApiError(e, t('catalog.lookup.failed'));
    }
  };

  if (!open) {
    return (
      <button
        type="button"
        className="text-xs text-primary underline-offset-2 hover:underline"
        onClick={() => setOpen(true)}
        data-testid="source-lookup-toggle"
      >
        {t('catalog.lookup.toggle')}
      </button>
    );
  }

  return (
    <div className="space-y-1 rounded-md border border-dashed p-2">
      <div className="flex gap-2">
        <Input
          autoFocus
          className="h-8 font-mono text-xs"
          placeholder={t('catalog.lookup.placeholder')}
          value={value}
          onChange={(e) => setValue(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === 'Enter') {
              e.preventDefault();
              void submit();
            }
          }}
          data-testid="source-lookup-input"
        />
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={lookup.isPending || !value.trim()}
          onClick={() => void submit()}
          data-testid="source-lookup-submit"
        >
          {lookup.isPending ? (
            <Loader2 className="mr-1 h-3.5 w-3.5 animate-spin" />
          ) : (
            <SearchCheck className="mr-1 h-3.5 w-3.5" />
          )}
          {t('catalog.lookup.submit')}
        </Button>
      </div>
      <p className="text-[11px] text-muted-foreground">{t('catalog.lookup.hint')}</p>
    </div>
  );
}
