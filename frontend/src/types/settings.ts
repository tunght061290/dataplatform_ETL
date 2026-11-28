// Types for Sprint G3 system settings.

export interface SectionOut {
  section: string;
  items: Record<string, unknown>;
  masked_keys: string[];
}

export interface PublicBranding {
  app_name: string;
  logo_url: string | null;
  favicon_url: string | null;
  primary_color: string;
  // [P1-3 audit 2026-05-19] Conditional render tab LDAP/AD trên LoginPage.
  ldap_enabled?: boolean;
}

export interface TestResult {
  ok: boolean;
  message: string;
  detail?: Record<string, unknown> | null;
}
