import { Spin } from 'antd';
import { lazy, Suspense } from 'react';

import type { CodeEditorProps } from './CodeEditor';

// ACE weighs a few hundred KB: load it only when an editor is shown.
const CodeEditor = lazy(() => import('./CodeEditor'));

/** Form.Item passes value/onChange to its direct child, so Suspense lives inside. */
export function LazyCodeEditor(props: CodeEditorProps) {
  return (
    <Suspense fallback={<Spin />}>
      <CodeEditor {...props} />
    </Suspense>
  );
}
