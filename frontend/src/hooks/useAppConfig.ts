import { useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import { ingestNamespaces } from '@/lib/lakeNamespaces';

export interface AppConfig {
  lakehouse_database: string;
  lakehouse_target_fingerprint: string;
  lakehouse_service: string;
  sink_kind: string;
  sink_label: string;
  cdc_max_tables_per_pipeline: number;
  cdc_slot_size: number;
  batch_source_default_reader_budget: number;
  batch_source_max_reader_budget: number;
  batch_source_small_table_concurrency: number;
}

// [SS fork 2026-08-06] Runtime lakehouse config từ backend — thay cho các
// các fallback DB đích/`iceberg_catalog.raw` cũ khắp FE. Đổi DB đích
// chỉ cần đổi env `LAKEHOUSE_DATABASE` + restart backend, không rebuild FE.
export function useAppConfig() {
  return useQuery<AppConfig>({
    queryKey: ['app-config'],
    queryFn: async () => (await api.get<AppConfig>('/public/app-config')).data,
    staleTime: 30_000,
    gcTime: Infinity,
    refetchOnMount: 'always',
    refetchOnWindowFocus: true,
    retry: 1,
  });
}

/** Ingest namespaces (current first, legacy `raw` after it). */
export function useIngestNamespaces(): string[] {
  const { data } = useAppConfig();
  return ingestNamespaces(data?.lakehouse_database);
}
