/**
 * Monogram for the app logo: first letter of each word, max 2 —
 * "Data Platform" → "DP". Login and Sidebar must show the same mark
 * (Login used `slice(0, 2)` → "DA" while the Sidebar showed "DP").
 */
export function brandInitials(name: string | null | undefined): string {
  const words = (name ?? '').trim().split(/\s+/).filter(Boolean);
  if (words.length === 0) return 'DP';
  if (words.length === 1) return words[0].slice(0, 2).toUpperCase();
  return (words[0][0] + words[1][0]).toUpperCase();
}
