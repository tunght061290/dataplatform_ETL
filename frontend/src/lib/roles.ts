import type { User } from '@/types/user';

/**
 * Whether the account may act as any of `roles`.
 *
 * Gate on this rather than `user.roles`: a custom role such as `de_1` inherits
 * a builtin one, and comparing the raw assignment against builtin names hides
 * screens the role is entitled to and blocks calls the API would allow.
 * `effective_roles` is absent only on a response predating the field, in which
 * case the raw list is the best available answer.
 */
export function hasRole(
  user: Pick<User, 'roles' | 'effective_roles'> | null | undefined,
  ...roles: string[]
): boolean {
  if (!user) return false;
  const held = user.effective_roles?.length ? user.effective_roles : user.roles;
  return roles.some((role) => held.includes(role));
}
