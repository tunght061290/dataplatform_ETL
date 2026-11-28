/**
 * Monaco editor local bundle setup.
 *
 * Import this file (as a side-effect) BEFORE rendering any <Editor> component.
 * Without this, @monaco-editor/react fetches from cdn.jsdelivr.net — which is
 * blocked in on-prem / air-gapped deployments.
 *
 * Pattern: pass the locally-installed monaco instance to loader.config() so the
 * react wrapper skips CDN entirely and uses the bundled node_modules copy.
 * Workers use Vite's `?worker` ESM import to bundle the editor worker inline.
 *
 * [2026-05-29] Added for SQL Workspace on-prem fix.
 */
import { loader } from '@monaco-editor/react';
import * as monaco from 'monaco-editor';
import EditorWorker from 'monaco-editor/esm/vs/editor/editor.worker?worker';

// Tell Vite-bundled Monaco which worker to use for the base editor.
// We only need the generic editor worker (not language-specific workers like
// ts/json/css) because SQL is handled via a manual completion provider, not
// the built-in language server.
(
  window as Window &
    typeof globalThis & {
      MonacoEnvironment?: { getWorker: (_: string, _label: string) => Worker };
    }
).MonacoEnvironment = {
  getWorker(_: string, _label: string) {
    return new EditorWorker();
  },
};

// Use local monaco bundle (bypasses CDN loader).
loader.config({ monaco });
