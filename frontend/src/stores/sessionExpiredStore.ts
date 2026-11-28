// [Session UX 2026-06-23] Khi refresh token fail (lâu ko dùng → BE reject),
// trước đây api.ts silent redirect về /login + toast. User báo "ko hỏi gì
// mà tự logout luôn". Store này flip flag → <SessionExpiredDialog> hiện
// modal hỏi confirm trước khi redirect.
import { create } from 'zustand';

interface SessionExpiredState {
  expired: boolean;
  markExpired: () => void;
  dismiss: () => void;
}

export const useSessionExpiredStore = create<SessionExpiredState>((set) => ({
  expired: false,
  markExpired: () => set({ expired: true }),
  dismiss: () => set({ expired: false }),
}));
