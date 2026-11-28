import i18n from 'i18next';
import { initReactI18next } from 'react-i18next';
import vi from './vi.json';
import en from './en.json';

// Đọc locale từ uiStore persisted state (zustand persist key "ui-state")
function getInitialLocale(): 'vi' | 'en' {
  try {
    const raw = localStorage.getItem('ui-state');
    if (raw) {
      const parsed = JSON.parse(raw);
      const loc = parsed?.state?.locale;
      if (loc === 'vi' || loc === 'en') return loc;
    }
  } catch {
    // ignore
  }
  return 'vi';
}

i18n.use(initReactI18next).init({
  resources: {
    vi: { translation: vi },
    en: { translation: en },
  },
  lng: getInitialLocale(),
  fallbackLng: 'vi',
  interpolation: { escapeValue: false },
});

// `{{job, prefixJob}}` — " (job 123)" when there is a job id, nothing when
// there is none (a per-item state such as "running" or "running:123").
// Without it i18next printed the id glued to the word before it.
i18n.services.formatter?.add('prefixJob', (value: unknown) =>
  value ? ` (job ${String(value)})` : '',
);

export default i18n;
