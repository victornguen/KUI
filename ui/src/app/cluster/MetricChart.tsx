import { useQuery } from '@tanstack/react-query';
import { Card, Typography } from 'antd';

import { formatCount, formatRate } from '@/shared/format/number';
import { LineChart } from '@/shared/ui/LineChart';

import { fetchMetrics } from '../api/kafka-api';

/** Messages per second of a topic, or lag of a group, over the sampled history. */
export function MetricChart({ cluster, kind, name }: { cluster: string; kind: 'topic' | 'group'; name: string }) {
  const metrics = useQuery({
    queryKey: ['metrics', cluster, kind, name],
    queryFn: () => fetchMetrics(cluster, { [kind]: name }),
    refetchInterval: 30_000,
  });
  const data = metrics.data;
  if (!data?.enabled) return null;
  const found = (kind === 'topic' ? data.topics : data.groups).find((item) => item.name === name);
  const title = kind === 'topic' ? 'Messages produced per second' : 'Lag over time';
  const format = kind === 'topic' ? formatRate : formatCount;
  const latest = found?.values[found.values.length - 1];
  return (
    <Card
      size="small"
      title={title}
      extra={latest !== undefined && <Typography.Text strong>{format(latest)}</Typography.Text>}
    >
      {found && data.times.length >= 2 ? (
        <LineChart
          times={data.times}
          values={found.values}
          format={format}
          height={140}
          ariaLabel={`${title} of ${name}`}
        />
      ) : (
        <Typography.Text type="secondary">
          Collecting: the chart appears after two samples, {String(data.intervalSeconds ?? 30)} s apart.
        </Typography.Text>
      )}
    </Card>
  );
}
