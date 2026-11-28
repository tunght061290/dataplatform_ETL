import * as React from 'react';
import { Input } from '@/components/ui/input';

type BaseProps = Omit<React.ComponentProps<typeof Input>, 'value' | 'onChange' | 'type' | 'min' | 'max'>;

export interface NumericInputProps extends BaseProps {
  value: number | null | undefined;
  /** Called with the parsed number while typing, `null` when cleared. */
  onValueChange: (value: number | null) => void;
  min?: number;
  max?: number;
  /** Reject decimals (the draft keeps them until blur, then rounds). */
  integer?: boolean;
  /** Restored on blur when the field is left empty. Omit to allow empty (null). */
  emptyValue?: number;
}

function parse(raw: string, integer: boolean): number | null {
  const s = raw.trim().replace(',', '.');
  if (s === '' || s === '-' || s === '.' || s === '-.') return null;
  const n = Number(s);
  if (!Number.isFinite(n)) return null;
  return integer ? Math.trunc(n) : n;
}

/**
 * Number field that keeps what the user types as text.
 *
 * `<Input type="number" value={n} onChange={e => set(Number(e.target.value))}>`
 * turned a cleared box into 0 (or a `|| 1` fallback) instantly, so deleting
 * "1" to type "4" produced "14". Here clearing stays empty while typing; range
 * clamping and the empty fallback happen on blur only.
 */
export const NumericInput = React.forwardRef<HTMLInputElement, NumericInputProps>(
  ({ value, onValueChange, min, max, integer = false, emptyValue, onBlur, ...props }, ref) => {
    const external = value === null || value === undefined || Number.isNaN(value) ? '' : String(value);
    const [text, setText] = React.useState(external);

    // Resync only when the value changed from outside (reset, load, preset).
    React.useEffect(() => {
      if (parse(text, integer) !== (external === '' ? null : Number(external))) setText(external);
      // eslint-disable-next-line react-hooks/exhaustive-deps -- external changes only
    }, [external]);

    return (
      <Input
        ref={ref}
        {...props}
        type="text"
        inputMode={integer ? 'numeric' : 'decimal'}
        value={text}
        onChange={(e) => {
          const raw = e.target.value;
          if (!/^-?\d*([.,]\d*)?$/.test(raw.trim())) return;
          setText(raw);
          onValueChange(parse(raw, integer));
        }}
        onBlur={(e) => {
          let n = parse(text, integer);
          if (n === null) {
            if (emptyValue !== undefined) {
              n = emptyValue;
            }
          } else {
            if (min !== undefined && n < min) n = min;
            if (max !== undefined && n > max) n = max;
          }
          setText(n === null ? '' : String(n));
          onValueChange(n);
          onBlur?.(e);
        }}
      />
    );
  },
);
NumericInput.displayName = 'NumericInput';
