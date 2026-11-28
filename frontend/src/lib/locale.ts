// [Module 12 P1-3 2026-05-19] Cross-tab locale sync — user đổi Vi→En ở tab A,
// tab B vẫn Vi. Fix bằng BroadcastChannel: setLocale() phát message →
// các tab khác listen và đổi i18n.changeLanguage() nếu khác.
//
// `BroadcastChannel` available trong tất cả modern browser (Chrome 54+, FF 38+,
// Safari 15.4+). Desktop-only target nên không cần polyfill.
import i18n from '@/i18n';
import { useUIStore, type Locale } from '@/stores/uiStore';

const CHANNEL_NAME = 'dataplatform:locale';

const channel: BroadcastChannel | null =
  typeof BroadcastChannel !== 'undefined' ? new BroadcastChannel(CHANNEL_NAME) : null;

interface LocaleMessage {
  type: 'changed';
  lang: string;
}

function isLocale(v: string): v is Locale {
  return v === 'vi' || v === 'en';
}

// Listener — wired once khi module load (main.tsx import './lib/locale').
// Nếu tab khác broadcast 'changed' → switch language + sync uiStore để radio
// tick di chuyển. Trước đây chỉ đổi i18n nhưng quên cập nhật uiStore →
// `value={locale}` ở UserMenu không update → tick không chuyển sang option mới.
channel?.addEventListener('message', (event: MessageEvent<LocaleMessage>) => {
  const msg = event.data;
  if (msg && msg.type === 'changed' && msg.lang && isLocale(msg.lang)) {
    if (i18n.language !== msg.lang) {
      void i18n.changeLanguage(msg.lang);
    }
    if (useUIStore.getState().locale !== msg.lang) {
      useUIStore.getState().setLocale(msg.lang);
    }
  }
});

export function setLocale(lang: string) {
  if (!isLocale(lang)) return;
  if (i18n.language !== lang) {
    void i18n.changeLanguage(lang);
  }
  // Cập nhật uiStore để DropdownMenuRadioGroup (controlled bởi `value={locale}`)
  // re-render và tick tròn move sang option vừa chọn. Persisted bởi zustand
  // nên reload tab vẫn giữ.
  if (useUIStore.getState().locale !== lang) {
    useUIStore.getState().setLocale(lang);
  }
  channel?.postMessage({ type: 'changed', lang } satisfies LocaleMessage);
}
