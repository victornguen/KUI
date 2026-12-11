import { PlusOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Input, Space, Table, Tag, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import { fetchConnectClusters } from '../api/kafka-api';
import type { Connector } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { CreateConnectorModal } from './CreateConnectorModal';
import { ConnectState } from './state';

export function ConnectPage() {
  const { cluster, can } = useCluster();
  const navigate = useNavigate();
  const [search, setSearch] = useState('');
  const [creatingIn, setCreatingIn] = useState<string | null>(null);
  const connects = useQuery({
    queryKey: ['connect', cluster],
    queryFn: () => fetchConnectClusters(cluster),
    refetchInterval: 10_000,
  });
  const needle = search.trim().toLowerCase();

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Typography.Title level={3}>Kafka Connect</Typography.Title>
      {connects.isError && (
        <Alert type="error" showIcon message="Failed to load connectors" description={connects.error.message} />
      )}
      <Input
        allowClear
        aria-label="Search connectors"
        placeholder="Search by name, class or topic"
        style={{ width: 320 }}
        value={search}
        onChange={(event) => {
          setSearch(event.target.value);
        }}
      />
      {(connects.data ?? []).map((connect) => (
        <Space key={connect.name} direction="vertical" style={{ width: '100%' }}>
          <Space>
            <Typography.Title level={5} style={{ margin: 0 }}>
              {connect.name}
            </Typography.Title>
            {can('admin') && !connect.error && (
              <Button
                size="small"
                icon={<PlusOutlined />}
                onClick={() => {
                  setCreatingIn(connect.name);
                }}
              >
                New connector
              </Button>
            )}
          </Space>
          {connect.error && <Alert type="error" showIcon message={connect.error} />}
          <Table<Connector>
            rowKey="name"
            size="small"
            dataSource={connect.connectors.filter((connector) =>
              [connector.name, connector.config['connector.class'] ?? '', connector.config.topics ?? '']
                .join(' ')
                .toLowerCase()
                .includes(needle)
            )}
            pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
            columns={[
              {
                title: 'Connector',
                dataIndex: 'name',
                sorter: (a, b) => a.name.localeCompare(b.name),
                render: (name: string) => (
                  <Link to={`${encodeURIComponent(connect.name)}/${encodeURIComponent(name)}`}>{name}</Link>
                ),
              },
              { title: 'Type', dataIndex: 'type', render: (type: string) => <Tag>{type}</Tag> },
              {
                title: 'Class',
                render: (_: unknown, connector) => connector.config['connector.class']?.split('.').pop() ?? '—',
              },
              {
                title: 'State',
                render: (_: unknown, connector) => <ConnectState state={connector.connector.state} />,
              },
              {
                title: 'Tasks',
                align: 'right',
                render: (_: unknown, connector) => {
                  const failed = connector.tasks.filter((task) => task.state === 'FAILED').length;
                  const running = connector.tasks.filter((task) => task.state === 'RUNNING').length;
                  return (
                    <Space size={4}>
                      {`${String(running)} / ${String(connector.tasks.length)}`}
                      {failed > 0 && <Tag color="error">{`${String(failed)} failed`}</Tag>}
                    </Space>
                  );
                },
              },
            ]}
          />
        </Space>
      ))}
      {creatingIn && (
        <CreateConnectorModal
          cluster={cluster}
          connect={creatingIn}
          onClose={() => {
            setCreatingIn(null);
          }}
          onCreated={(name) => {
            const target = `${encodeURIComponent(creatingIn)}/${encodeURIComponent(name)}`;
            setCreatingIn(null);
            void connects.refetch();
            navigate(target);
          }}
        />
      )}
    </Space>
  );
}
