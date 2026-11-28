// [Session UX 2026-06-23] Modal thay thế silent redirect khi refresh token
// hết hạn. Mounted ở Root; chỉ render khi useSessionExpiredStore.expired=true.
// Không cancellable — phiên đã hết nên user buộc phải đăng nhập lại; nút duy
// nhất là "Đăng nhập lại" → redirect /login (postLoginRedirect đã được lưu
// sẵn ở api.ts trước khi mark expired).
import { useTranslation } from 'react-i18next';
import { useState } from 'react';
import { Loader2, LogOut } from 'lucide-react';
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from '@/components/ui/alert-dialog';
import { useSessionExpiredStore } from '@/stores/sessionExpiredStore';
import { useAuthStore } from '@/stores/authStore';

export function SessionExpiredDialog() {
  const { t } = useTranslation();
  const expired = useSessionExpiredStore((s) => s.expired);
  const dismiss = useSessionExpiredStore((s) => s.dismiss);

  const [busy, setBusy] = useState(false);
  const onSignIn = async () => {
    setBusy(true);
    // Clear local auth state ở đây thay vì trong handleSessionExpired —
    // nếu clear sớm, ProtectedRoute redirect /login luôn (silent logout
    // user phản ánh). Đợi user click button rồi mới flip auth state.
    // Dismiss AFTER logout: closing first let the app re-render protected
    // pages (and fire more 401s) while the logout request was in flight.
    try {
      await useAuthStore.getState().logout();
    } catch {
      /* BE call có thể fail vì cookie đã invalid; logout() tự catch + clear */
    }
    dismiss();
    // window.location.replace thay vì navigate() — không có Router context
    // ở Root level. Replace để back button không quay lại trang protected.
    window.location.replace('/login');
  };

  return (
    <AlertDialog open={expired}>
      <AlertDialogContent
        // Chặn Esc — phiên đã hết, không có "Cancel" nghĩa là gì hợp lý.
        // (AlertDialog tự chặn click outside theo mặc định nên không cần
        // onPointerDownOutside — prop đó không thuộc AlertDialogContent.)
        onEscapeKeyDown={(e: KeyboardEvent) => e.preventDefault()}
      >
        <AlertDialogHeader>
          <AlertDialogTitle>{t('auth.sessionExpiredTitle')}</AlertDialogTitle>
          <AlertDialogDescription>
            {t('auth.sessionExpiredDesc')}
          </AlertDialogDescription>
        </AlertDialogHeader>
        <AlertDialogFooter>
          <AlertDialogAction
            disabled={busy}
            onClick={(e) => {
              e.preventDefault();
              void onSignIn();
            }}
          >
            {busy ? <Loader2 className="mr-2 h-4 w-4 animate-spin" /> : <LogOut className="mr-2 h-4 w-4" />}
            {t('auth.signInAgain')}
          </AlertDialogAction>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
