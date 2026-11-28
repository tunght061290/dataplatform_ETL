import type { PortfolioState } from '@/hooks/usePipelinePortfolio';
import type { Tone } from './StateBar';

/** Reading order for the state bar: settled-good first, then work in flight,
 * then degraded, then failed, then the states that carry no outcome at all.
 * Left to right the bar tells the same story an operator would tell out loud. */
export const stateOrder: PortfolioState[] = [
  'success', 'running', 'finalizing', 'waiting', 'partial_success',
  'failed', 'canceled', 'not_run', 'no_activity', 'cdc_configured', 'unknown',
];

export const stateTone: Record<PortfolioState, Tone> = {
  success: 'success',
  running: 'info',
  finalizing: 'info',
  waiting: 'info',
  partial_success: 'warning',
  failed: 'danger',
  canceled: 'neutral',
  not_run: 'neutral',
  no_activity: 'neutral',
  cdc_configured: 'neutral',
  unknown: 'neutral',
};

export const toneBadge: Record<Tone, 'success' | 'danger' | 'warning' | 'info' | 'muted'> = {
  success: 'success',
  danger: 'danger',
  warning: 'warning',
  info: 'info',
  neutral: 'muted',
};
