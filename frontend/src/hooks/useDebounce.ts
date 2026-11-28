import { useEffect, useState } from 'react';

/**
 * Returns a value that updates `delay` ms after `value` stops changing.
 * Use to throttle expensive operations triggered by typing (search, filters).
 *
 *   const [search, setSearch] = useState('');
 *   const debounced = useDebounce(search, 300);
 *   useQuery({ queryKey: ['x', debounced], ... });
 */
export function useDebounce<T>(value: T, delay = 300): T {
  const [debounced, setDebounced] = useState(value);

  useEffect(() => {
    const id = window.setTimeout(() => setDebounced(value), delay);
    return () => window.clearTimeout(id);
  }, [value, delay]);

  return debounced;
}
