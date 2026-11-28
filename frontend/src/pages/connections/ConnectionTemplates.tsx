// C4 — Connection template gallery. Snowsight-parity "Add data source" picker
// shown at top of create dialog. Click a card → form prefills db_type + port +
// suggested role + description. User can still tweak everything.
//
// Kept inline (not a separate dialog) — single-dialog UX feels less heavy than
// a 2-step wizard, in line with project preference for Linear/Notion patterns.
import { useTranslation } from 'react-i18next';
import { Database, FileBox, Files, Globe, Server } from 'lucide-react';
import { cn } from '@/lib/utils';
import type { ConnRole, DbType } from '@/types/connection';

export interface ConnectionTemplate {
  key: string;
  label: string;
  db_type: DbType;
  port: number;
  /** i18n key for the card description / tooltip */
  descriptionKey: string;
  roles: ConnRole[];
  /** Lucide icon component */
  icon: typeof Database;
  /** Tailwind text color for the icon to give cards visual variety */
  accent: string;
}

// Curated subset — Vietnamese banks/insurers' most common stacks land first.
// All 9 templates render in the grid; if the list ever exceeds ~12 we'll add
// an overflow affordance, but for now nothing is hidden.
export const CONNECTION_TEMPLATES: ConnectionTemplate[] = [
  {
    key: 'pg',
    label: 'PostgreSQL',
    db_type: 'postgresql',
    port: 5432,
    descriptionKey: 'connections.template.pg',
    roles: ['source'],
    icon: Database,
    accent: 'text-sky-500',
  },
  {
    key: 'mysql',
    label: 'MySQL',
    db_type: 'mysql',
    port: 3306,
    descriptionKey: 'connections.template.mysql',
    roles: ['source'],
    icon: Database,
    accent: 'text-orange-500',
  },
  {
    key: 'starrocks',
    label: 'StarRocks (Lakehouse)',
    db_type: 'starrocks',
    port: 9030,
    descriptionKey: 'connections.template.starrocks',
    roles: ['sink'],
    icon: Server,
    accent: 'text-violet-500',
  },
  {
    key: 'singlestore',
    label: 'SingleStore',
    db_type: 'singlestore',
    port: 3306,
    descriptionKey: 'connections.template.singlestore',
    roles: ['source', 'sink'],
    icon: Server,
    accent: 'text-fuchsia-500',
  },
  {
    key: 'oracle',
    label: 'Oracle',
    db_type: 'oracle',
    port: 1521,
    descriptionKey: 'connections.template.oracle',
    roles: ['source'],
    icon: Database,
    accent: 'text-red-500',
  },
  {
    key: 'sqlserver',
    label: 'SQL Server',
    db_type: 'sqlserver',
    port: 1433,
    descriptionKey: 'connections.template.sqlserver',
    roles: ['source'],
    icon: Database,
    accent: 'text-blue-500',
  },
  {
    key: 's3',
    label: 'S3 / MinIO',
    db_type: 's3',
    port: 443,
    descriptionKey: 'connections.template.s3',
    roles: ['source', 'sink'],
    icon: FileBox,
    accent: 'text-amber-500',
  },
  {
    key: 'rest',
    label: 'REST API',
    db_type: 'rest_api',
    port: 443,
    descriptionKey: 'connections.template.rest',
    roles: ['source'],
    icon: Globe,
    accent: 'text-emerald-500',
  },
  {
    key: 'file',
    label: 'CSV / Files',
    db_type: 'file',
    port: 0,
    descriptionKey: 'connections.template.file',
    roles: ['source'],
    icon: Files,
    accent: 'text-stone-500',
  },
];

interface Props {
  selectedDbType: DbType;
  onSelect: (tpl: ConnectionTemplate) => void;
}

export function ConnectionTemplateGallery({ selectedDbType, onSelect }: Props) {
  const { t } = useTranslation();
  return (
    <div className="rounded-md border bg-muted/20 p-3">
      <div className="mb-2 flex items-center justify-between">
        <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">
          {t('connections.templateGalleryTitle')}
        </span>
        <span className="text-[11px] text-muted-foreground">
          {t('connections.templateGalleryHint')}
        </span>
      </div>
      <div className="grid grid-cols-3 sm:grid-cols-4 md:grid-cols-5 gap-2">
        {CONNECTION_TEMPLATES.map((tpl) => {
          const Icon = tpl.icon;
          const active = tpl.db_type === selectedDbType;
          const desc = t(tpl.descriptionKey, {
            defaultValue:
              tpl.db_type === 'snapshot_folder'
                ? 'Đọc thư mục snapshot qua SSH'
                : tpl.label,
          });
          return (
            <button
              key={tpl.key}
              type="button"
              onClick={() => onSelect(tpl)}
              className={cn(
                'group relative flex flex-col items-start gap-1 rounded-md border bg-background p-2 text-left transition-all',
                'hover:border-primary hover:shadow-sm',
                active && 'border-primary ring-1 ring-primary',
              )}
              title={desc}
            >
              <Icon className={cn('h-5 w-5 shrink-0', tpl.accent)} />
              <span className="text-xs font-medium leading-tight truncate w-full">
                {tpl.label}
              </span>
              {/* Two lines: one line cut 9/10 descriptions mid-word. */}
              <span className="text-[10px] leading-snug text-muted-foreground line-clamp-2 w-full">
                {desc}
              </span>
            </button>
          );
        })}
      </div>
    </div>
  );
}
