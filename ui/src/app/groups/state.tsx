import { Tag } from 'antd';

const COLORS: Record<string, string> = {
  Stable: 'green',
  Empty: 'default',
  PreparingRebalance: 'orange',
  CompletingRebalance: 'orange',
  Dead: 'red',
};

export function GroupState({ state }: { state: string }) {
  return <Tag color={COLORS[state] ?? 'default'}>{state || 'Unknown'}</Tag>;
}

export function Lag({ lag }: { lag: number }) {
  if (lag < 0) return <span>—</span>;
  return (
    <span style={lag > 0 ? { color: 'var(--ant-color-warning-text)', fontWeight: 500 } : {}}>
      {lag.toLocaleString()}
    </span>
  );
}
