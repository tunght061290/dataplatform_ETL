// [Module 12 P0-4 2026-05-19] Command Palette open/close — single source of
// truth so the `useGlobalKeyboardShortcuts` hook in AppLayout drives it from
// one keyboard listener, while Header (search button) and Sidebar (workspace
// search button) just dispatch `open()`.
//
// Trước đây Header + Sidebar đều register độc lập keydown listener cho Cmd/
// Ctrl+K (mỗi nơi giữ local `paletteOpen` state), pattern dễ break nếu future
// refactor đụng vào guard `showQuickActions`.
import { create } from 'zustand';

interface CommandPaletteState {
  open: boolean;
  setOpen: (open: boolean) => void;
  toggle: () => void;
}

export const useCommandPaletteStore = create<CommandPaletteState>((set) => ({
  open: false,
  setOpen: (open) => set({ open }),
  toggle: () => set((s) => ({ open: !s.open })),
}));
