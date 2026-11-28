import type { KeyboardEvent, MouseEvent } from 'react';

/**
 * Props that make a clickable table row / card behave like a link:
 * Enter/Space opens it, Ctrl/Cmd+click and middle-click open a new tab.
 * Rows with only an onClick could not be reached by keyboard and lost the
 * browser's "open in new tab" gestures.
 *
 * Clicks that start on an inner control (button, link, input) are left to
 * that control.
 */
export function rowLinkProps(href: string, navigate: (to: string) => void) {
  return {
    role: 'link' as const,
    tabIndex: 0,
    onClick: (e: MouseEvent<HTMLElement>) => {
      if (isFromInnerControl(e.target, e.currentTarget)) return;
      if (e.ctrlKey || e.metaKey || e.shiftKey) {
        window.open(href, '_blank', 'noopener');
        return;
      }
      navigate(href);
    },
    onAuxClick: (e: MouseEvent<HTMLElement>) => {
      if (e.button !== 1 || isFromInnerControl(e.target, e.currentTarget)) return;
      e.preventDefault();
      window.open(href, '_blank', 'noopener');
    },
    onKeyDown: (e: KeyboardEvent<HTMLElement>) => {
      if (e.target !== e.currentTarget) return;
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        navigate(href);
      }
    },
  };
}

/**
 * Props that make a clickable non-route table row (opening a modal, drawer,
 * or expanding details) keyboard-accessible (Tab + Enter/Space) without
 * intercepting clicks/keys from inner interactive controls.
 */
export function rowActionProps(onActivate: () => void) {
  return {
    tabIndex: 0,
    onClick: (e: MouseEvent<HTMLElement>) => {
      if (isFromInnerControl(e.target, e.currentTarget)) return;
      onActivate();
    },
    onKeyDown: (e: KeyboardEvent<HTMLElement>) => {
      if (e.target !== e.currentTarget) return;
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        onActivate();
      }
    },
  };
}

function isFromInnerControl(target: EventTarget | null, current: EventTarget): boolean {
  const el = target as HTMLElement | null;
  const interactive = el?.closest?.('a,button,input,select,textarea,label,[role="button"],[role="checkbox"],[role="switch"]');
  return !!interactive && interactive !== current;
}

/** True while a modal dialog/sheet is open — page-level shortcuts must not
 *  act behind it (Ctrl+F in the DAG, "?" in the workspace did). */
export function modalOpen(): boolean {
  return !!document.querySelector('[role="dialog"][data-state="open"], [role="alertdialog"][data-state="open"]');
}
