import {
  useMutation,
  useQuery,
  useQueryClient,
  type Query,
} from '@tanstack/react-query';
import api from '@/lib/api';
import type {
  CatalogCrawlRunListResponse,
  CatalogLookupResponse,
  CatalogFreshnessResponse,
  CatalogPatternPreview,
  CatalogRefreshResponse,
  CatalogSchemasResponse,
  PatternPreviewPayload,
  SourceTableCacheListResponse,
} from '@/types/catalog';
import type { CrawlFilter } from '@/types/connection';

const QK_BASE = ['catalog'] as const;
const qkSchemas = (id: string) => [...QK_BASE, id, 'schemas'] as const;
const qkTables = (id: string, params: TablesParams) =>
  [...QK_BASE, id, 'tables', params] as const;
const qkRuns = (id: string) => [...QK_BASE, id, 'runs'] as const;
const qkFreshness = (id: string, ttl: number) =>
  [...QK_BASE, id, 'freshness', ttl] as const;

export interface TablesParams {
  schema?: string;
  search?: string;
  // CDC pickers pass 'TABLE' — LogMiner cannot capture a view.
  object_type?: 'TABLE' | 'VIEW';
  page?: number;
  page_size?: number;
}

export function useCatalogSchemas(connectionId: string | undefined) {
  return useQuery({
    queryKey: connectionId ? qkSchemas(connectionId) : [...QK_BASE, 'noop'],
    queryFn: async () => {
      const { data } = await api.get<CatalogSchemasResponse>(
        `/connections/${connectionId}/catalog/schemas`
      );
      return data;
    },
    enabled: !!connectionId,
    staleTime: 30_000,
  });
}

export function useCatalogTables(
  connectionId: string | undefined,
  params: TablesParams = {}
) {
  return useQuery({
    queryKey: connectionId ? qkTables(connectionId, params) : [...QK_BASE, 'noop'],
    queryFn: async () => {
      const q: Record<string, unknown> = {
        page: params.page ?? 1,
        page_size: params.page_size ?? 20,
      };
      if (params.schema) q.schema = params.schema;
      if (params.search) q.search = params.search;
      if (params.object_type) q.object_type = params.object_type;
      const { data } = await api.get<SourceTableCacheListResponse>(
        `/connections/${connectionId}/catalog/tables`,
        { params: q }
      );
      return data;
    },
    enabled: !!connectionId,
    staleTime: 15_000,
  });
}

// React Query v5 cho phép `refetchInterval` là function nhận query → number.
// Dùng để adaptive-poll (1s khi đang chạy, 3s khi idle) — caller truyền
// function-form để khỏi tự manage state interval.
type RunsRefetchInterval =
  | number
  | ((
      q: Query<CatalogCrawlRunListResponse>,
    ) => number | false | undefined);

export function useCatalogRuns(
  connectionId: string | undefined,
  options: { refetchInterval?: RunsRefetchInterval } = {}
) {
  return useQuery({
    queryKey: connectionId ? qkRuns(connectionId) : [...QK_BASE, 'noop'],
    queryFn: async () => {
      const { data } = await api.get<CatalogCrawlRunListResponse>(
        `/connections/${connectionId}/catalog/runs`,
        { params: { page: 1, page_size: 10 } }
      );
      return data;
    },
    enabled: !!connectionId,
    refetchInterval: options.refetchInterval,
  });
}

/**
 * [2026-05-28 lazy refresh] Lấy độ tươi catalog cho connection.
 * Truyền `triggerIfStale=true` khi mở wizard để BE auto-fire crawl nếu cũ.
 * Caller chịu trách nhiệm refetch /tables sau khi crawl xong (poll qua runs).
 */
export function useCatalogFreshness(
  connectionId: string | undefined,
  options: {
    ttlSeconds?: number;
    triggerIfStale?: boolean;
    refetchInterval?: number | false;
    enabled?: boolean;
  } = {},
) {
  const ttl = options.ttlSeconds ?? 300;
  const trigger = options.triggerIfStale ?? false;
  return useQuery({
    queryKey: connectionId ? qkFreshness(connectionId, ttl) : [...QK_BASE, 'noop'],
    queryFn: async () => {
      const { data } = await api.get<CatalogFreshnessResponse>(
        `/connections/${connectionId}/catalog/freshness`,
        { params: { ttl_seconds: ttl, trigger_if_stale: trigger } },
      );
      return data;
    },
    enabled: (options.enabled ?? true) && !!connectionId,
    refetchInterval: options.refetchInterval,
    staleTime: 10_000,
  });
}

export function useTriggerCatalogRefresh() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (connectionId: string) =>
      api
        .post<CatalogRefreshResponse>(
          `/connections/${connectionId}/catalog/refresh`
        )
        .then((r) => r.data),
    onSuccess: (_data, connectionId) => {
      qc.invalidateQueries({ queryKey: qkRuns(connectionId) });
      // [2026-05-28] also bump freshness so the "Cập nhật N phút trước" badge
      // flips to "Đang làm mới..." immediately after the trigger.
      qc.invalidateQueries({
        queryKey: [...QK_BASE, connectionId, 'freshness'],
      });
    },
  });
}

export function usePreviewPattern() {
  return useMutation({
    mutationFn: ({
      connectionId,
      payload,
    }: {
      connectionId: string;
      payload: PatternPreviewPayload;
    }) =>
      api
        .post<CatalogPatternPreview>(
          `/connections/${connectionId}/catalog/preview-pattern`,
          payload
        )
        .then((r) => r.data),
  });
}

/**
 * [2026-10-13] Read one Oracle table/view by name straight from the source and
 * cache it — for objects created after the nightly crawl.
 */
export function useLookupCatalogObject(connectionId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: { schema_name: string; object_name: string }) =>
      api
        .post<CatalogLookupResponse>(
          `/connections/${connectionId}/catalog/lookup`,
          body,
        )
        .then((r) => r.data),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: [...QK_BASE, connectionId] });
    },
  });
}

export function useUpdateCrawlFilter() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({
      connectionId,
      filter,
    }: {
      connectionId: string;
      filter: CrawlFilter;
    }) =>
      api
        .put<CrawlFilter>(`/connections/${connectionId}/crawl-filter`, filter)
        .then((r) => r.data),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['connections'] });
    },
  });
}
