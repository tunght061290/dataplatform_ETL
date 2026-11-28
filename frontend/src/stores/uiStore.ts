import { create } from 'zustand';
import { persist } from 'zustand/middleware';

export type Theme = 'light' | 'dark';
export type Locale = 'vi' | 'en';
// 2026-05-27 — Terminology overlay (2 internal layers → 2 user-facing zones).
// 'auto' = derive from role (admin/de = tech ON, da/business = tech OFF).
// 'on'   = always show Raw/Mart.
// 'off'  = always show Hồ dữ liệu / Kho phân tích.
export type TechMode = 'auto' | 'on' | 'off';

interface UIState {
  sidebarCollapsed: boolean;
  toggleSidebar: () => void;
  setSidebarCollapsed: (collapsed: boolean) => void;

  theme: Theme;
  setTheme: (theme: Theme) => void;
  toggleTheme: () => void;

  locale: Locale;
  setLocale: (locale: Locale) => void;

  // D-017 (2026-05-16) — Business Mode: hide SQL editor in workspace,
  // show AI Copilot chat as the primary interface. For users không biết SQL.
  businessMode: boolean;
  setBusinessMode: (on: boolean) => void;
  toggleBusinessMode: () => void;

  techMode: TechMode;
  setTechMode: (mode: TechMode) => void;
}

export const useUIStore = create<UIState>()(
  persist(
    (set) => ({
      sidebarCollapsed: false,
      toggleSidebar: () => set((s) => ({ sidebarCollapsed: !s.sidebarCollapsed })),
      setSidebarCollapsed: (collapsed) => set({ sidebarCollapsed: collapsed }),

      theme: 'light',
      setTheme: (theme) => set({ theme }),
      toggleTheme: () => set((s) => ({ theme: s.theme === 'light' ? 'dark' : 'light' })),

      locale: 'vi',
      setLocale: (locale) => set({ locale }),

      businessMode: false,
      setBusinessMode: (on) => set({ businessMode: on }),
      toggleBusinessMode: () => set((s) => ({ businessMode: !s.businessMode })),

      techMode: 'auto',
      setTechMode: (mode) => set({ techMode: mode }),
    }),
    { name: 'ui-state' },
  ),
);
