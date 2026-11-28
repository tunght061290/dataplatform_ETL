// Monaco wrapper với PostgreSQL syntax + shortcut Ctrl+Enter / Ctrl+S.
// Theme tự đổi theo `uiStore` (light/dark).
//
// Expose ref API `getRunnableSql()`:
//   - Nếu user đang **bôi đen** một đoạn → trả đoạn đó.
//   - Nếu không có selection → split SQL theo `;` (an toàn quote/comment),
//     trả về **statement chứa con trỏ**. Giống cách SQL Developer chạy.
//
// A8 — RBAC-aware autocomplete: nhận `schemaTree` (đã được introspect bằng
// SchemaExplorer qua query lên information_schema, tức tự nhiên RBAC-aware
// vì user chỉ thấy bảng/cột họ SELECT được). Provider gợi ý:
//   - Sau `FROM ` / `JOIN ` → `schema.table` candidates
//   - Sau `<schema>.` → tables trong schema đó
//   - Sau `<schema>.<table>.` → columns
//   - Bare identifier → keywords + bare table names (low priority)
// [2026-05-29] Load Monaco from local node_modules (air-gapped / on-prem).
// This MUST be imported before the Editor component is rendered.
import '@/lib/monacoSetup';
import { forwardRef, useEffect, useImperativeHandle, useRef } from 'react';
import Editor, { type OnMount } from '@monaco-editor/react';
import type { IDisposable, languages as MonacoLanguages, editor as MonacoEditor } from 'monaco-editor';
import { useUIStore } from '@/stores/uiStore';
import { ErrorBoundary } from '@/components/layout/ErrorBoundary';

export interface SchemaColumn {
  name: string;
  type: string;
}
export interface SchemaTable {
  name: string;
  columns: SchemaColumn[];
}
export interface SchemaNamespace {
  name: string;
  tables: SchemaTable[];
  /** Catalog source — determines SQL prefix for this schema's tables.
   *  'iceberg' → iceberg_catalog.<schema>.<table>
   *  'starrocks' → <schema>.<table>  */
  src?: 'iceberg' | 'starrocks';
}

interface Props {
  value: string;
  onChange: (sql: string) => void;
  onRun: () => void;
  onSave: () => void;
  /** Schema tree từ SchemaExplorer (auto-fetched, RBAC-filtered). */
  schemaTree?: SchemaNamespace[];
  /** One Monaco model per workspace tab — keeps each tab's undo history
   *  (switching tabs reused one model and wiped undo). */
  path?: string;
}

export interface SqlEditorHandle {
  /**
   * Lấy đoạn SQL "đáng chạy" tại thời điểm hiện tại:
   *   1. selection nếu có
   *   2. statement chứa con trỏ (delimit bằng `;`)
   *   3. fallback: toàn bộ text
   */
  getRunnableSql: () => string;
  /**
   * ISS-36 — chèn `text` tại vị trí con trỏ (hoặc thay phần đang bôi đen).
   * Dùng Monaco `executeEdits` để giữ undo stack + di chuyển con trỏ về
   * cuối đoạn vừa chèn. Nếu editor chưa mount, trả về false để caller
   * fallback (vd append vào value).
   */
  insertAtCursor: (text: string) => boolean;
}

/** Tách SQL thành các statement an toàn quote/comment. */
function splitStatements(
  sql: string,
): Array<{ start: number; end: number; text: string }> {
  const out: Array<{ start: number; end: number; text: string }> = [];
  let start = 0;
  let inSingle = false;
  let inDouble = false;
  let inLine = false;
  let inBlock = false;
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i];
    const next = sql[i + 1];
    if (inLine) {
      if (ch === '\n') inLine = false;
      continue;
    }
    if (inBlock) {
      if (ch === '*' && next === '/') {
        inBlock = false;
        i++;
      }
      continue;
    }
    if (inSingle) {
      if (ch === "'" && sql[i - 1] !== '\\') inSingle = false;
      continue;
    }
    if (inDouble) {
      if (ch === '"' && sql[i - 1] !== '\\') inDouble = false;
      continue;
    }
    if (ch === "'") inSingle = true;
    else if (ch === '"') inDouble = true;
    else if (ch === '-' && next === '-') inLine = true;
    else if (ch === '/' && next === '*') inBlock = true;
    else if (ch === ';') {
      out.push({ start, end: i, text: sql.slice(start, i) });
      start = i + 1;
    }
  }
  if (start < sql.length) {
    out.push({ start, end: sql.length, text: sql.slice(start) });
  }
  return out.filter((s) => s.text.trim().length > 0);
}

const SqlEditor = forwardRef<SqlEditorHandle, Props>(function SqlEditor(
  { value, onChange, onRun, onSave, schemaTree, path },
  ref,
) {
  const theme = useUIStore((s) => s.theme);
  const editorRef = useRef<Parameters<OnMount>[0] | null>(null);
  const monacoRef = useRef<Parameters<OnMount>[1] | null>(null);

  // refs để callback shortcut luôn gọi handler mới nhất (không bị stale)
  const onRunRef = useRef(onRun);
  const onSaveRef = useRef(onSave);
  useEffect(() => {
    onRunRef.current = onRun;
    onSaveRef.current = onSave;
  }, [onRun, onSave]);

  // schemaTree dùng trong completion provider — giữ trong ref để provider
  // không cần re-register mỗi lần tree refresh.
  const schemaRef = useRef<SchemaNamespace[]>(schemaTree ?? []);
  useEffect(() => {
    schemaRef.current = schemaTree ?? [];
  }, [schemaTree]);

  // Provider disposable — register 1 lần on mount, dispose on unmount.
  const completionProviderRef = useRef<IDisposable | null>(null);

  useImperativeHandle(
    ref,
    (): SqlEditorHandle => ({
      getRunnableSql() {
        const editor = editorRef.current;
        const model = editor?.getModel();
        if (!editor || !model) return value;

        const sel = editor.getSelection();
        if (sel && !sel.isEmpty()) {
          const sub = model.getValueInRange(sel).trim();
          if (sub) return sub;
        }

        const pos = editor.getPosition();
        const fullText = model.getValue();
        if (!pos) return fullText;
        const offset = model.getOffsetAt(pos);
        const stmts = splitStatements(fullText);
        for (const s of stmts) {
          // Câu lệnh chứa con trỏ: offset trong [start, end+1]
          // (+1 để khi con trỏ đặt ngay TRƯỚC `;` vẫn match).
          if (offset >= s.start && offset <= s.end + 1) return s.text.trim();
        }
        // Con trỏ nằm sau dấu `;` cuối → chạy statement cuối cùng có nội dung
        if (stmts.length > 0) return stmts[stmts.length - 1].text.trim();
        return fullText;
      },
      insertAtCursor(text: string) {
        const editor = editorRef.current;
        if (!editor) return false;
        const sel = editor.getSelection();
        const pos = editor.getPosition();
        // Build a range from selection (or zero-width range at cursor).
        const range = sel
          ? sel
          : pos
            ? {
                startLineNumber: pos.lineNumber,
                endLineNumber: pos.lineNumber,
                startColumn: pos.column,
                endColumn: pos.column,
              }
            : null;
        if (!range) return false;
        editor.executeEdits('insert-at-cursor', [
          { range, text, forceMoveMarkers: true },
        ]);
        editor.focus();
        return true;
      },
    }),
    [value],
  );

  // Cleanup provider khi unmount để tránh leak / duplicate suggestions.
  useEffect(() => {
    return () => {
      completionProviderRef.current?.dispose();
      completionProviderRef.current = null;
    };
  }, []);

  // [M12-M1 audit round 3] Prevent browser native Save dialog when Ctrl+S is
  // pressed inside Monaco. addCommand() routes to our handler but doesn't
  // always preventDefault on the DOM event. Ref stores the DOM handler so it
  // can be cleaned up on unmount.
  const ctrlSHandlerRef = useRef<((e: KeyboardEvent) => void) | null>(null);
  useEffect(() => {
    return () => {
      // Cleanup on unmount
      if (ctrlSHandlerRef.current && editorRef.current) {
        const el = editorRef.current.getDomNode();
        if (el) el.removeEventListener('keydown', ctrlSHandlerRef.current, true);
      }
    };
  }, []);

  const handleMount: OnMount = (editor, monaco) => {
    editorRef.current = editor;
    monacoRef.current = monaco;
    editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => onRunRef.current());
    editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.KeyS, () => onSaveRef.current());

    // [M12-M1 audit round 3] DOM-level keydown on the editor container
    // to reliably preventDefault the browser's native Save dialog.
    const el = editor.getDomNode();
    if (el) {
      const handler = (e: KeyboardEvent) => {
        if ((e.ctrlKey || e.metaKey) && e.key === 's') {
          e.preventDefault();
          onSaveRef.current();
        }
      };
      ctrlSHandlerRef.current = handler;
      el.addEventListener('keydown', handler, true);
    }

    // A8 — register schema-aware completion provider.
    completionProviderRef.current?.dispose();
    completionProviderRef.current = monaco.languages.registerCompletionItemProvider('sql', {
      triggerCharacters: ['.', ' '],
      provideCompletionItems: (
        model: MonacoEditor.ITextModel,
        position: { lineNumber: number; column: number },
      ) => {
        const tree = schemaRef.current;
        const word = model.getWordUntilPosition(position);
        const range = {
          startLineNumber: position.lineNumber,
          endLineNumber: position.lineNumber,
          startColumn: word.startColumn,
          endColumn: word.endColumn,
        };
        const lineUntil = model
          .getValueInRange({
            startLineNumber: position.lineNumber,
            endLineNumber: position.lineNumber,
            startColumn: 1,
            endColumn: position.column,
          })
          .toLowerCase();

        const suggestions: MonacoLanguages.CompletionItem[] = [];
        const Kind = monaco.languages.CompletionItemKind;

        // Detect qualifier: <schema>. or <schema>.<table>.
        // Phải capture trước cả `word` đang gõ (Monaco đã tách `word`).
        const qualMatch = /([A-Za-z_][\w]*)(?:\.([A-Za-z_][\w]*))?\.\s*[\w]*$/.exec(
          lineUntil + word.word,
        );

        if (qualMatch) {
          const [, q1, q2] = qualMatch;
          if (q2) {
            // <schema>.<table>. → columns
            const ns = tree.find((s) => s.name.toLowerCase() === q1.toLowerCase());
            const tbl = ns?.tables.find((t) => t.name.toLowerCase() === q2.toLowerCase());
            if (tbl) {
              for (const c of tbl.columns) {
                suggestions.push({
                  label: c.name,
                  kind: Kind.Field,
                  insertText: c.name,
                  detail: c.type,
                  range,
                });
              }
            }
          } else {
            // <schema>. → tables
            const ns = tree.find((s) => s.name.toLowerCase() === q1.toLowerCase());
            if (ns) {
              for (const t of ns.tables) {
                suggestions.push({
                  label: t.name,
                  kind: Kind.Class,
                  insertText: t.name,
                  detail: `table · ${t.columns.length} cols`,
                  range,
                });
              }
            }
          }
        } else {
          // No qualifier: tùy ngữ cảnh
          const afterFromJoin = /\b(from|join|into|update|table)\s+\w*$/i.test(lineUntil + word.word);

          // Schemas (high priority sau FROM/JOIN).
          // [2026-05-29] Use src to determine catalog prefix:
          //   iceberg → iceberg_catalog.<schema>.<table>
          //   starrocks (or unknown) → <schema>.<table>
          const nsPrefix = (ns: SchemaNamespace) =>
            ns.src === 'iceberg' ? `iceberg_catalog.${ns.name}` : ns.name;

          for (const ns of tree) {
            suggestions.push({
              label: ns.name,
              kind: Kind.Module,
              insertText: nsPrefix(ns) + '.',
              detail: `schema · ${ns.tables.length} tables`,
              sortText: afterFromJoin ? `a_${ns.name}` : `m_${ns.name}`,
              range,
              command: { id: 'editor.action.triggerSuggest', title: '' },
            });
          }

          // Bare table names — gợi ý nhưng low priority để không spam
          for (const ns of tree) {
            const fq = nsPrefix(ns);
            for (const t of ns.tables) {
              suggestions.push({
                label: `${fq}.${t.name}`,
                kind: Kind.Class,
                insertText: `${fq}.${t.name}`,
                detail: `${t.columns.length} cols`,
                sortText: afterFromJoin ? `b_${t.name}` : `z_${t.name}`,
                range,
              });
            }
          }
        }

        return { suggestions };
      },
    });
  };

  return (
    <ErrorBoundary label="SQL Editor" variant="block">
      <Editor
        language="sql"
        path={path}
        value={value}
        onChange={(v) => onChange(v ?? '')}
        onMount={handleMount}
        theme={theme === 'dark' ? 'vs-dark' : 'light'}
        options={{
          minimap: { enabled: false },
          fontSize: 13,
          scrollBeyondLastLine: false,
          wordWrap: 'on',
          automaticLayout: true,
          tabSize: 2,
          renderLineHighlight: 'line',
          scrollbar: { verticalScrollbarSize: 10, horizontalScrollbarSize: 10 },
        }}
      />
    </ErrorBoundary>
  );
});

export default SqlEditor;

export { formatSqlBasic } from '@/lib/sqlFormat';
