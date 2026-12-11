import { CrownOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Card, Col, Drawer, Row, Space, Statistic, Table, Tag, Typography } from 'antd';
import { useState } from 'react';

import { formatBytes } from '@/shared/format/bytes';

import { fetchBrokerConfig, fetchOverview } from '../api/kafka-api';
import type { Broker } from '../api/schemas';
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
      {data && <Typography.Text type="secondary">Cluster ID {data.id}</Typography.Text>}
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
