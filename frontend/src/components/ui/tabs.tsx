import {
  createContext,
  useContext,
  useId,
  useMemo,
  useState,
  type ComponentProps,
  type ReactNode,
} from 'react';
import type { KeyboardEvent } from 'react';
import { cn } from '@/lib/utils';

function onTabListKeyDown(e: KeyboardEvent<HTMLDivElement>) {
  if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(e.key)) return;
  const tabs = Array.from(
    e.currentTarget.querySelectorAll<HTMLButtonElement>('[role="tab"]:not([disabled])'),
  ).filter((el) => el.closest('[role="tablist"]') === e.currentTarget);
  if (tabs.length === 0) return;
  const current = tabs.indexOf(document.activeElement as HTMLButtonElement);
  let next = current;
  if (e.key === 'Home') next = 0;
  else if (e.key === 'End') next = tabs.length - 1;
  else if (e.key === 'ArrowRight') next = current < 0 ? 0 : (current + 1) % tabs.length;
  else next = current < 0 ? tabs.length - 1 : (current - 1 + tabs.length) % tabs.length;
  e.preventDefault();
  tabs[next].focus();
  tabs[next].click();
}

// Lightweight in-house Tabs (no @radix-ui/react-tabs dep — Rule #3 cấm thêm
// package mới). API mirror shadcn để future-proof drop-in nếu Radix tabs
// được phê duyệt. Keyboard theo WAI-ARIA Tabs: ←/→ (và Home/End) chuyển tab,
// chỉ tab đang chọn nằm trong thứ tự Tab (roving tabindex).

interface TabsContextValue {
  value: string;
  setValue: (v: string) => void;
  groupId: string;
}

const TabsContext = createContext<TabsContextValue | null>(null);

function useTabsCtx(component: string) {
  const ctx = useContext(TabsContext);
  if (!ctx) {
    throw new Error(`${component} must be used inside <Tabs>`);
  }
  return ctx;
}

interface TabsProps {
  // Required only for uncontrolled mode. When `value` is provided the tabs
  // are fully controlled by the parent and `defaultValue` is ignored.
  defaultValue?: string;
  value?: string;
  onValueChange?: (v: string) => void;
  className?: string;
  children: ReactNode;
}

export function Tabs({
  defaultValue,
  value: controlled,
  onValueChange,
  className,
  children,
}: TabsProps) {
  const [internal, setInternal] = useState(defaultValue ?? '');
  const groupId = useId();
  const isControlled = controlled !== undefined;
  const value = isControlled ? controlled! : internal;
  const ctx = useMemo<TabsContextValue>(
    () => ({
      value,
      setValue: (v) => {
        if (!isControlled) setInternal(v);
        onValueChange?.(v);
      },
      groupId,
    }),
    [value, isControlled, onValueChange, groupId],
  );
  return (
    <TabsContext.Provider value={ctx}>
      <div className={cn('flex flex-col gap-3', className)}>{children}</div>
    </TabsContext.Provider>
  );
}

export function TabsList({
  className,
  children,
  onKeyDown,
  ...props
}: ComponentProps<'div'>) {
  // [2026-05-31] Forward rest props (data-*, aria-*, id…) để có thể gắn
  // data-tour cho tour hướng dẫn + linh hoạt hơn. Trước đây chỉ nhận
  // className/children nên data-tour bị nuốt.
  return (
    <div
      role="tablist"
      className={cn(
        // max-w-full + overflow-x-auto: many tabs on a narrow screen scroll
        // instead of pushing the page wider than the viewport.
        'inline-flex h-10 max-w-full items-center justify-start gap-1 overflow-x-auto rounded-md bg-muted p-1 text-muted-foreground',
        className,
      )}
      onKeyDown={(e) => {
        onTabListKeyDown(e);
        onKeyDown?.(e);
      }}
      {...props}
    >
      {children}
    </div>
  );
}

interface TabsTriggerProps {
  value: string;
  disabled?: boolean;
  className?: string;
  children: ReactNode;
}

export function TabsTrigger({
  value,
  disabled,
  className,
  children,
}: TabsTriggerProps) {
  const ctx = useTabsCtx('TabsTrigger');
  const active = ctx.value === value;
  return (
    <button
      type="button"
      role="tab"
      id={`${ctx.groupId}-tab-${value}`}
      aria-selected={active}
      aria-controls={`${ctx.groupId}-panel-${value}`}
      tabIndex={active ? 0 : -1}
      disabled={disabled}
      onClick={() => ctx.setValue(value)}
      className={cn(
        'inline-flex items-center justify-center whitespace-nowrap rounded-sm px-3 py-1.5 text-sm font-medium ring-offset-background transition-all',
        'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-offset-2',
        'disabled:pointer-events-none disabled:opacity-50',
        active
          ? 'bg-background text-foreground shadow'
          : 'hover:text-foreground',
        className,
      )}
    >
      {children}
    </button>
  );
}

export function TabsContent({
  value,
  className,
  children,
}: {
  value: string;
  className?: string;
  children: ReactNode;
}) {
  const ctx = useTabsCtx('TabsContent');
  if (ctx.value !== value) return null;
  return (
    <div
      role="tabpanel"
      id={`${ctx.groupId}-panel-${value}`}
      aria-labelledby={`${ctx.groupId}-tab-${value}`}
      className={cn('mt-2 focus-visible:outline-none', className)}
    >
      {children}
    </div>
  );
}
