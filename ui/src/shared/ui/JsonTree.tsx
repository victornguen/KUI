import { Button, Typography } from 'antd';
import { useRef } from 'react';

import { parseJsonContainer } from '@/shared/format/detect';

import styles from './FormatViewer.module.css';

interface JsonNodeProps {
  name?: string;
  value: unknown;
  depth: number;
  canParseStrings: boolean;
}

function JsonNode({ name, value, depth, canParseStrings }: JsonNodeProps) {
  const label = name === undefined ? null : <span className={styles.key}>{name}: </span>;

  if (typeof value === 'object' && value !== null) {
    const entries = Object.entries(value as Record<string, unknown>);
    const brackets = Array.isArray(value) ? '[]' : '{}';
    return (
      <details open={depth < 2}>
        <summary>
          {label}
          <span className={styles.hint}>
            {brackets} {entries.length}
          </span>
        </summary>
        <div className={styles.children}>
          {entries.map(([key, item]) => (
            <JsonNode key={key} name={key} value={item} depth={depth + 1} canParseStrings={canParseStrings} />
          ))}
        </div>
      </details>
    );
  }

  if (typeof value === 'string') {
    const nested = canParseStrings ? parseJsonContainer(value) : null;
    if (nested) {
      return (
        <details>
          <summary>
            {label}
            <span className={styles.hint}>JSON in string</span>
          </summary>
          <div className={styles.children}>
            <JsonNode value={nested} depth={1} canParseStrings={false} />
          </div>
        </details>
      );
    }
    return (
      <div className={styles.leaf}>
        {label}
        <span className={styles.string}>{JSON.stringify(value)}</span>
      </div>
    );
  }

  return (
    <div className={styles.leaf}>
      {label}
      <span className={typeof value === 'number' ? styles.number : styles.literal}>{String(value)}</span>
    </div>
  );
}

interface JsonTreeProps {
  value: unknown;
}

export function JsonTree({ value }: JsonTreeProps) {
  const rootRef = useRef<HTMLDivElement>(null);

  function setAll(isOpen: boolean) {
    rootRef.current?.querySelectorAll('details').forEach((details) => {
      details.open = isOpen;
    });
  }

  return (
    <div className={styles.tree}>
      <div className={styles.toolbar}>
        <Typography.Text copyable={{ text: () => JSON.stringify(value, null, 2) }} />
        <Button
          size="small"
          type="link"
          onClick={() => {
            setAll(true);
          }}
        >
          Expand all
        </Button>
        <Button
          size="small"
          type="link"
          onClick={() => {
            setAll(false);
          }}
        >
          Collapse all
        </Button>
      </div>
      <div ref={rootRef} className={styles.root}>
        <JsonNode value={value} depth={0} canParseStrings />
      </div>
    </div>
  );
}
