import { useCallback, useEffect, useMemo, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import Joyride, {
  ACTIONS,
  EVENTS,
  STATUS,
  type CallBackProps,
  type Step,
} from 'react-joyride';
import { useGuidanceStore } from '@/stores/guidanceStore';
import { getTour, matchesRoute } from './tours';
import GuidedTooltip from './GuidedTooltip';

// [Guidance 2026-05-31] Mount DUY NHẤT 1 instance trong AppLayout (giống
// GlobalCommandPalette) để tránh xung đột overlay/portal Radix. Engine đọc
// activeTourId từ store, build steps từ registry, hỗ trợ:
//  - điều hướng tới đúng route của tour trước khi chạy
//  - chế độ autoplay (tự chuyển bước) cho cảm giác "AI demo"
//  - controlled stepIndex để Back/Next/skip + autoplay dùng chung 1 nguồn.
const AUTOPLAY_MS = 4500;

export default function GuidedTourHost() {
  const navigate = useNavigate();
  const { pathname } = useLocation();
  const activeTourId = useGuidanceStore((s) => s.activeTourId);
  const autoplay = useGuidanceStore((s) => s.autoplay);
  const markComplete = useGuidanceStore((s) => s.markComplete);
  const stopTour = useGuidanceStore((s) => s.stopTour);

  const tour = activeTourId ? getTour(activeTourId) : undefined;
  const [stepIndex, setStepIndex] = useState(0);
  const [ready, setReady] = useState(false);

  // Khi bắt đầu tour: nếu tour gắn 1 route cụ thể và đang không ở đó → điều
  // hướng tới, đợi DOM render rồi mới chạy (tránh target chưa tồn tại).
  useEffect(() => {
    if (!tour) {
      setReady(false);
      setStepIndex(0);
      return;
    }
    const needNav = tour.route !== '*' && !matchesRoute(tour.route, pathname);
    if (needNav) {
      navigate(tour.route);
      setReady(false);
      const id = window.setTimeout(() => setReady(true), 350);
      return () => window.clearTimeout(id);
    }
    setStepIndex(0);
    // 1 nhịp để layout/scroll ổn định trước khi spotlight.
    const id = window.setTimeout(() => setReady(true), 120);
    return () => window.clearTimeout(id);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeTourId]);

  const steps: Step[] = useMemo(() => {
    if (!tour) return [];
    return tour.steps.map((s) => ({
      target: s.target === 'center' ? 'body' : s.target,
      title: s.title,
      content: s.body,
      placement: s.target === 'center' ? 'center' : s.placement ?? 'auto',
      disableBeacon: true,
    }));
  }, [tour]);

  // Autoplay: tự tiến bước. Dừng ở bước cuối (để người dùng tự bấm "Xong").
  useEffect(() => {
    if (!ready || !autoplay || !tour) return;
    if (stepIndex >= steps.length - 1) return;
    const id = window.setTimeout(
      () => setStepIndex((i) => Math.min(i + 1, steps.length - 1)),
      AUTOPLAY_MS,
    );
    return () => window.clearTimeout(id);
  }, [ready, autoplay, stepIndex, steps.length, tour]);

  const handleCallback = useCallback(
    (data: CallBackProps) => {
      const { action, index, status, type } = data;
      if (status === STATUS.FINISHED || status === STATUS.SKIPPED) {
        if (activeTourId) markComplete(activeTourId);
        else stopTour();
        return;
      }
      // Đóng bằng nút X (ACTIONS.CLOSE) → kết thúc, đánh dấu đã xem.
      if (action === ACTIONS.CLOSE) {
        if (activeTourId) markComplete(activeTourId);
        else stopTour();
        return;
      }
      if (type === EVENTS.STEP_AFTER || type === EVENTS.TARGET_NOT_FOUND) {
        setStepIndex(index + (action === ACTIONS.PREV ? -1 : 1));
      }
    },
    [activeTourId, markComplete, stopTour],
  );

  if (!tour || !ready) return null;

  return (
    <Joyride
      steps={steps}
      stepIndex={stepIndex}
      run
      continuous
      // [2026-06-03 FIX UX] TẮT auto-scroll: trước đây joyride cuộn target lên
      // đầu viewport mỗi bước → bước trỏ vào container lớn/thấp (vd bảng model)
      // làm trang "nhảy tít xuống cuối, trắng xóa". Mọi tour giờ anchor vào
      // control ở TRÊN (tabs/nút/header) hoặc dùng placement 'center' (giữa màn)
      // → không cần scroll. disableScrollParentFix giữ để tránh bug nhảy của lib.
      disableScrolling
      disableScrollParentFix
      spotlightClicks={false}
      tooltipComponent={GuidedTooltip}
      callback={handleCallback}
      // disableAnimation: tooltip KHÔNG trượt khi chuyển bước → bấm "Tiếp" ổn
      // định (trước đây animate làm click trúng lúc đang dịch chuyển → kẹt).
      floaterProps={{ disableAnimation: true }}
      styles={{
        options: {
          // zIndex cao hơn Radix dialog (~50) + sidebar; dưới toast (sonner ~
          // rất cao nhưng không che spotlight vì khác vùng).
          zIndex: 10000,
          arrowColor: 'hsl(var(--popover))',
          overlayColor: 'rgba(15, 23, 42, 0.55)',
        },
        spotlight: { borderRadius: 8 },
      }}
    />
  );
}
