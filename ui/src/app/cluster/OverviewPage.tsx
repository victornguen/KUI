import { CrownOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Card, Col, Drawer, Row, Space, Statistic, Table, Tag, Typography } from 'antd';
import { useState } from 'react';
import { Link } from 'react-router-dom';

import { formatBytes } from '@/shared/format/bytes';
import { formatCount, formatRate } from '@/shared/format/number';
import { LineChart, Sparkline } from '@/shared/ui/LineChart';

import { fetchBrokerConfig, fetchMetrics, fetchOverview } from '../api/kafka-api';
import type { Broker, Series } from '../api/schemas';
import { ConfigTable } from './ConfigTable';
import { useCluster } from './useCluster';

function BrokerConfig({ cluster, broker, onClose }: { cluster: string; broker: number; onClose: () => void }) {
  const config = useQuery({
    queryKey: ['broker-config', cluster, broker],
    queryFn: () => fetchBrokerConfig(cluster, broker),
  });
  return (
    <Drawer title={`Broker ${String(broker)} settings`} open width={900} onClose={onClose}>
      {config.isError && (
        <Alert type="error" showIcon message="Failed to load settings" description={config.error.message} />
      )}
      <ConfigTable items={config.data ?? []} loading={config.isLoading} />
    </Drawer>
  );
}

function SeriesTable({
  title,
  items,
  unit,
  link,
  format,
}: {
  title: string;
  items: Series[];
  unit: string;
  link: (name: string) => string;
  format: (value: number) => string;
}) {
  return (
    <Card size="small" title={title}>
      <Table<Series>
        rowKey="name"
        size="small"
        pagination={false}
        dataSource={items}
        locale={{ emptyText: 'Nothing yet' }}
        columns={[
          { title: 'Name', dataIndex: 'name', render: (name: string) => <Link to={link(name)}>{name}</Link> },
          {
            title: 'Trend',
            render: (_: unknown, item) => <Sparkline values={item.values} ariaLabel={`${item.name} trend`} />,
          },
          {
            title: unit,
            align: 'right',
            render: (_: unknown, item) => format(item.values[item.values.length - 1] ?? 0),
          },
        ]}
      />
    </Card>
  );
}

/** Messages per second and consumer lag from the sampler, without JMX. */
function Activity({ cluster }: { cluster: string }) {
  const metrics = useQuery({
    queryKey: ['metrics', cluster],
    queryFn: () => fetchMetrics(cluster),
    refetchInterval: 30_000,
  });
  const data = metrics.data;
  if (!data?.enabled) return null;
  if (data.times.length < 2) {
    return (
      <Typography.Text type="secondary">
        Collecting activity: charts appear after two samples ({String(data.intervalSeconds ?? 30)} s apart).
      </Typography.Text>
    );
  }
  const latest = data.messagesPerSecond[data.messagesPerSecond.length - 1] ?? 0;
  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Card
        size="small"
        title="Messages produced per second"
        extra={<Typography.Text strong>{formatRate(latest)}</Typography.Text>}
      >
        <LineChart
          times={data.times}
          values={data.messagesPerSecond}
          format={formatRate}
          ariaLabel="Messages produced per second in the cluster"
        />
      </Card>
      <Row gutter={16}>
        <Col span={12}>
          <SeriesTable
            title="Busiest topics"
            unit="Now"
            items={data.topics}
            format={formatRate}
            link={(name) => `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(name)}`}
          />
        </Col>
        <Col span={12}>
          <SeriesTable
            title="Largest consumer lag"
            unit="Lag"
            items={data.groups}
            format={formatCount}
            link={(name) => `/clusters/${encodeURIComponent(cluster)}/groups/${encodeURIComponent(name)}`}
          />
        </Col>
      </Row>
    </Space>
  );
}

/** How unevenly partition leadership is spread: 0% is even. */
function leaderSkew(brokers: Broker[]): number {
  if (brokers.length < 2) return 0;
  const leaders = brokers.map((broker) => broker.leaders);
  const average = leaders.reduce((sum, value) => sum + value, 0) / brokers.length;
  return average > 0 ? Math.round(((Math.max(...leaders) - average) / average) * 100) : 0;
}

export function OverviewPage() {
  const { cluster } = useCluster();
  const overview = useQuery({ queryKey: ['overview', cluster], queryFn: () => fetchOverview(cluster) });
  const [broker, setBroker] = useState<number | null>(null);
  const data = overview.data;

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Typography.Title level={3}>Brokers</Typography.Title>
      {overview.isError && (
        <Alert type="error" showIcon message="Failed to load the cluster" description={overview.error.message} />
      )}
      <Row gutter={16}>
        <Col span={4}>
          <Card size="small">
            <Statistic title="Brokers" value={data?.brokers.length ?? '—'} />
          </Card>
        </Col>
        <Col span={4}>
          <Card size="small">
            <Statistic title="Topics" value={data?.topics ?? '—'} />
          </Card>
        </Col>
        <Col span={4}>
          <Card size="small">
            <Statistic title="Partitions" value={data?.partitions ?? '—'} />
          </Card>
        </Col>
        <Col span={4}>
          <Card size="small">
            <Statistic
              title="Under-replicated"
              value={data?.underReplicated ?? '—'}
              valueStyle={data?.underReplicated ? { color: 'var(--ant-color-warning)' } : {}}
            />
          </Card>
        </Col>
        <Col span={4}>
          <Card size="small">
            <Statistic
              title="Offline partitions"
              value={data?.offline ?? '—'}
              valueStyle={data?.offline ? { color: 'var(--ant-color-error)' } : {}}
            />
          </Card>
        </Col>
        <Col span={4}>
          <Card size="small">
            <Statistic
              title="Disk used"
              value={data ? formatBytes(data.brokers.reduce((sum, item) => sum + Math.max(item.size, 0), 0)) : '—'}
            />
          </Card>
        </Col>
      </Row>
      {data && (
        <Typography.Text type="secondary">
          Cluster ID {data.id} · leader skew {String(leaderSkew(data.brokers))}%
        </Typography.Text>
      )}
      <Table<Broker>
        rowKey="id"
        size="small"
        loading={overview.isLoading}
        dataSource={data?.brokers ?? []}
        pagination={false}
        columns={[
          {
            title: 'ID',
            dataIndex: 'id',
            render: (id: number, item) => (
              <Space>
                {id}
                {item.controller && (
                  <Tag icon={<CrownOutlined />} color="gold">
                    controller
                  </Tag>
                )}
              </Space>
            ),
          },
          { title: 'Host', render: (_: unknown, item) => `${item.host}:${String(item.port)}` },
          { title: 'Rack', dataIndex: 'rack', render: (rack?: string) => rack ?? '—' },
          { title: 'Leader of', dataIndex: 'leaders', align: 'right' },
          { title: 'Replicas', dataIndex: 'replicas', align: 'right' },
          { title: 'Disk used', dataIndex: 'size', align: 'right', render: (size: number) => formatBytes(size) },
          {
            render: (_: unknown, item) => (
              <Button
                size="small"
                onClick={() => {
                  setBroker(item.id);
                }}
              >
                Settings
              </Button>
            ),
          },
        ]}
      />
      <Activity cluster={cluster} />
      {broker !== null && (
        <BrokerConfig
          cluster={cluster}
          broker={broker}
          onClose={() => {
            setBroker(null);
          }}
        />
      )}
    </Space>
  );
}
