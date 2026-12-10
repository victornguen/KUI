import { type Detected, hexDump } from '@/shared/format/detect';

import styles from './FormatViewer.module.css';
import { JsonTree } from './JsonTree';

interface FormatViewerProps {
  value: Detected;
}

export function FormatViewer({ value }: FormatViewerProps) {
  switch (value.kind) {
    case 'json':
      return <JsonTree value={value.value} />;
    case 'xml':
      return (
        <pre className={styles.code}>
          <code>{value.text}</code>
        </pre>
      );
    case 'jwt':
      return (
        <div className={styles.jwt}>
          <div className={styles.caption}>JWT{value.prefix ? ` (${value.prefix})` : ''}: header</div>
          <JsonTree value={value.header} />
          <div className={styles.caption}>JWT: payload</div>
          <JsonTree value={value.payload} />
          <div className={styles.caption}>Signature: {value.signature || 'none'}</div>
        </div>
      );
    case 'binary':
      return (
        <div>
          <div className={styles.caption}>Binary data, {value.bytes.length} bytes</div>
          <pre className={styles.code}>{hexDump(value.bytes)}</pre>
        </div>
      );
    case 'text':
      return <pre className={styles.text}>{value.text}</pre>;
  }
}
