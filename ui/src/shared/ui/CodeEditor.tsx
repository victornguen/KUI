import 'ace-builds/src-noconflict/ace';
import 'ace-builds/src-noconflict/mode-json';
import 'ace-builds/src-noconflict/mode-xml';
import 'ace-builds/src-noconflict/mode-text';
import 'ace-builds/src-noconflict/mode-protobuf';
import 'ace-builds/src-noconflict/mode-sql';
import 'ace-builds/src-noconflict/theme-tomorrow';
import 'ace-builds/src-noconflict/ext-searchbox';

import ace from 'ace-builds';
import jsonWorkerUrl from 'ace-builds/src-noconflict/worker-json?url';
import xmlWorkerUrl from 'ace-builds/src-noconflict/worker-xml?url';
import AceEditor from 'react-ace';

// The workers underline syntax errors as you type, like VS Code. Load them by
// URL, not from a blob: the Content-Security-Policy allows only same-origin scripts.
ace.config.set('loadWorkerFromBlob', false);
ace.config.setModuleUrl('ace/mode/json_worker', jsonWorkerUrl);
ace.config.setModuleUrl('ace/mode/xml_worker', xmlWorkerUrl);

export type EditorMode = 'json' | 'xml' | 'text' | 'protobuf' | 'sql';

export interface CodeEditorProps {
  value?: string;
  onChange?: (value: string) => void;
  mode: EditorMode;
  readOnly?: boolean;
  height?: string;
  ariaLabel?: string;
}

/** ACE editor with line numbers, folding, bracket matching, multi-cursor and Ctrl/Cmd+F search. */
export default function CodeEditor({ value, onChange, mode, readOnly, height = '320px', ariaLabel }: CodeEditorProps) {
  return (
    <AceEditor
      mode={mode}
      theme="tomorrow"
      width="100%"
      height={height}
      fontSize={13}
      value={value ?? ''}
      onChange={onChange}
      readOnly={readOnly}
      showPrintMargin={false}
      highlightActiveLine
      editorProps={{ $blockScrolling: true }}
      onLoad={(editor) => {
        if (ariaLabel) editor.textInput.getElement().setAttribute('aria-label', ariaLabel);
      }}
      setOptions={{
        tabSize: 2,
        useSoftTabs: true,
        showFoldWidgets: true,
        displayIndentGuides: true,
        behavioursEnabled: true,
        wrapBehavioursEnabled: true,
      }}
      style={{ border: '1px solid #d9d9d9', borderRadius: 6 }}
    />
  );
}
