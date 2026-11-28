import { create } from 'zustand';
import { persist } from 'zustand/middleware';

// [Guidance 2026-05-31] Store điều phối tour hướng dẫn in-app (react-joyride).
// - activeTourId: tour đang chạy (null = không chạy).
// - completedTourIds: các tour đã xem xong → dùng để KHÔNG auto-bật lại.
// - autoplay: tự chuyển bước (cho chế độ "AI demo" — cảm giác tự chạy).
// Persist completedTourIds vào localStorage để first-run chỉ chạy 1 lần.
interface GuidanceState {
  activeTourId: string | null;
  autoplay: boolean;
  /** Drawer "Hỏi trợ lý AI" đang mở. */
  helpOpen: boolean;
  setHelpOpen: (open: boolean) => void;
  completedTourIds: string[];
  /** Tour mà user đã bấm X tắt bong bóng gợi ý lần đầu (không hiện lại). */
  dismissedHintIds: string[];
  startTour: (id: string, opts?: { autoplay?: boolean }) => void;
  stopTour: () => void;
  markComplete: (id: string) => void;
  isCompleted: (id: string) => boolean;
  dismissHint: (id: string) => void;
  /** Có nên hiện bong bóng gợi ý cho tour này không (chưa xem & chưa tắt). */
  shouldHint: (id: string) => boolean;
  resetAll: () => void;
}

export const useGuidanceStore = create<GuidanceState>()(
  persist(
    (set, get) => ({
      activeTourId: null,
      autoplay: false,
      helpOpen: false,
      setHelpOpen: (open) => set({ helpOpen: open }),
      completedTourIds: [],
      dismissedHintIds: [],
      startTour: (id, opts) =>
        set({ activeTourId: id, autoplay: opts?.autoplay ?? false }),
      stopTour: () => set({ activeTourId: null, autoplay: false }),
      markComplete: (id) =>
        set((s) => ({
          activeTourId: null,
          autoplay: false,
          completedTourIds: s.completedTourIds.includes(id)
            ? s.completedTourIds
            : [...s.completedTourIds, id],
        })),
      isCompleted: (id) => get().completedTourIds.includes(id),
      dismissHint: (id) =>
        set((s) => ({
          dismissedHintIds: s.dismissedHintIds.includes(id)
            ? s.dismissedHintIds
            : [...s.dismissedHintIds, id],
        })),
      shouldHint: (id) => {
        const s = get();
        return !s.completedTourIds.includes(id) && !s.dismissedHintIds.includes(id);
      },
      resetAll: () =>
        set({ completedTourIds: [], dismissedHintIds: [], activeTourId: null }),
    }),
    {
      name: 'guidance-state',
      // Persist completedTourIds + dismissedHintIds — activeTourId là phiên
      // hiện tại, không lưu.
      partialize: (s) => ({
        completedTourIds: s.completedTourIds,
        dismissedHintIds: s.dismissedHintIds,
      }),
    },
  ),
);
