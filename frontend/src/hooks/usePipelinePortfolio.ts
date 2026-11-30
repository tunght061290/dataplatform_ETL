import {useQuery} from '@tanstack/react-query';
import api from '@/lib/api';

export const portfolioStates = ['success', 'failed', 'partial_success', 'running', 'waiting', 'finalizing', 'canceled', 'not_run', 'no_activity', 'unknown', 'cdc_configured'] as const;
export type PortfolioState = typeof portfolioStates[number];
export type PortfolioEntity = 'pipeline' | 'table';
export type PortfolioDimension = 'system' | 'connection' | 'db_type' | 'pipeline_type' | 'sync_mode' | 'schedule_type';
export interface PortfolioCount extends Record<PortfolioState, number> {
  entity_kind: PortfolioEntity;
  total: number;
  verified: number;
  group_key?: string;
}
export interface PortfolioItem {
  entity_id: string;
  entity_kind: PortfolioEntity;
  pipeline_id: string;
  pipeline_name: string;
  pipeline_type: string;
  system: string;
  connection: string;
  db_type: string;
  sync_mode: string;
  table_schema: string | null;
  table_name: string | null;
  target_table: string | null;
  run_id: string | null;
  observed_at: string | null;
  error_message: string | null;
  state: PortfolioState;
  configuration_status: string;
  verified: boolean | null;
}
export interface Portfolio {
  totals: PortfolioCount[];
  groups: PortfolioCount[];
  items: PortfolioItem[];
  detail_total: number;
  pipelines_without_table_inventory: number;
  distinct_source_tables: number;
  observed_at: string;
  facets: {systems: string[] | null; db_types: string[] | null};
  page: number;
  page_size: number;
}
export interface PortfolioParams {
  dimension: PortfolioDimension;
  system: string;
  pipeline_type: string;
  db_type: string;
  hours: number;
  entity: PortfolioEntity;
  state: string;
  group: string;
  page: number;
}
export function usePipelinePortfolio(params: PortfolioParams, live: boolean, enabled = true) {
  return useQuery({queryKey:['pipeline-portfolio', params], enabled,
    queryFn: () => api.get<Portfolio>('/monitoring/dashboard/portfolio', {params}).then(r=>r.data),
    staleTime:15_000, retry:1, refetchInterval:live ? 30_000 : false,
    refetchOnWindowFocus:live, refetchIntervalInBackground:false});
}
