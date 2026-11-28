export interface User {
  id: string;
  username: string;
  email: string;
  full_name: string;
  roles: string[];
  /** Assigned roles plus the builtin each custom role inherits. */
  effective_roles?: string[];
  is_active: boolean;
  note: string | null;
  auth_source?: string;
  /** ABAC: organisational unit (scope for personas). */
  org_id?: string | null;
  /** ABAC: clearance level 1–5 (personas may require a minimum). */
  clearance_level?: number;
  last_login_at: string | null;
  created_at: string;
  updated_at: string;
}

export interface LoginResponse {
  access_token: string;
  refresh_token: string;
  token_type: 'bearer';
  expires_in: number;
  user: User;
}
