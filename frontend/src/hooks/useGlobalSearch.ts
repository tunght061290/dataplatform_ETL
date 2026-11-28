import { useQuery } from '@tanstack/react-query';
import api from '@/lib/api';
import { useDebounce } from '@/hooks/useDebounce';
import type { GlobalSearchResponse } from '@/types/search';

/**
 * Federated search across assets / pipelines / connections / transforms /
 * saved queries. Debounced 250ms so typing in Cmd+K palette doesn't flood
 * the API on every keystroke (T1.9, addresses UX_AUDIT I5).
 */
export function useGlobalSearch(q: string, enabled = true) {
  const debounced = useDebounce(q, 250);
  const trimmed = debounced.trim();

  return useQuery<GlobalSearchResponse>({
    queryKey: ['search', 'global', trimmed],
    queryFn: async () => {
      const { data } = await api.get<GlobalSearchResponse>('/search/global', {
        params: { q: trimmed, limit: 5 },
      });
      return data;
    },
    enabled: enabled && trimmed.length > 0,
    staleTime: 10_000,
    placeholderData: (prev) => prev, // keep previous results visible while typing
  });
}
