import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { ConfirmDialog } from '@/components/ui/confirm-dialog';
import { useAuthStore } from '@/stores/authStore';

/** Logout asks first: a stray click used to drop the session (and any unsaved
 * wizard step or SQL draft) straight to the login screen. */
export function useLogoutConfirm() {
  const navigate = useNavigate();
  const logout = useAuthStore((s) => s.logout);
  const [open, setOpen] = useState(false);

  const dialog = (
    <ConfirmDialog
      open={open}
      onOpenChange={setOpen}
      title="Đăng xuất?"
      description="Bạn sẽ thoát khỏi phiên làm việc hiện tại. Các thay đổi chưa lưu sẽ bị mất."
      confirmLabel="Đăng xuất"
      cancelLabel="Ở lại"
      tone="danger"
      onConfirm={async () => {
        await logout();
        navigate('/login', { replace: true });
      }}
    />
  );

  return { requestLogout: () => setOpen(true), logoutDialog: dialog };
}
