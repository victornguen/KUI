import { Tag } from 'antd';

const COLORS: Record<string, string> = {
  RUNNING: 'success',
  PAUSED: 'warning',
  STOPPED: 'default',
  FAILED: 'error',
  UNASSIGNED: 'processing',
  RESTARTING: 'processing',
};

export function ConnectState({ state }: { state: string }) {
  return <Tag color={COLORS[state] ?? 'default'}>{state}</Tag>;
}
