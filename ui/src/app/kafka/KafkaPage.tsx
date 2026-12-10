import { useList } from '@refinedev/core';
import { Alert, Input, Select, Space, Table, Tag, Typography } from 'antd';
import { Link, useSearchParams } from 'react-router-dom';

import type { Topic } from '../api/schemas';

function messageCount(topic: Topic): number {
  return topic.partitions.reduce((sum, partition) => sum + partition.high - partition.low, 0);
}

export function KafkaPage() {
  const [params, setParams] = useSearchParams();
  const clusters = useList<{ id: string }>({ resource: 'clusters', pagination: { mode: 'off' } });
  const clusterNames = clusters.result.data.map((item) => item.id);
  const cluster = params.get('cluster') ?? clusterNames[0] ?? '';
  const search = params.get('q') ?? '';

  const topics = useList<Topic>({
    resource: 'topics',
    pagination: { mode: 'off' },
    meta: { cluster },
    queryOptions: { enabled: cluster !== '' },
  });
  const visibleTopics = topics.result.data.filter((topic) =>
    topic.name.toLowerCase().includes(search.trim().toLowerCase())
  );

  function update(name: string, value: string) {
    const next = new URLSearchParams(params);
    if (value) next.set(name, value);
    else next.delete(name);
    setParams(next, { replace: true });
  }

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Typography.Title level={3}>Topics</Typography.Title>
      {clusters.query.isError && (
        <Alert type="error" showIcon message="Failed to load clusters" description={clusters.query.error.message} />
      )}
      {topics.query.isError && (
        <Alert type="error" showIcon message="Failed to load topics" description={topics.query.error.message} />
      )}
      <Space wrap>
        <label htmlFor="kafka-cluster">Cluster</label>
        <Select
          id="kafka-cluster"
          style={{ width: 160 }}
          value={cluster || undefined}
          loading={clusters.query.isLoading}
          options={clusterNames.map((name) => ({ value: name, label: name }))}
          onChange={(value) => {
            update('cluster', value ?? '');
          }}
        />
        <Input
          aria-label="Search topics by name"
          placeholder="Search by name"
          allowClear
          value={search}
          style={{ width: 280 }}
          onChange={(event) => {
            update('q', event.target.value);
          }}
        />
      </Space>
      <Table<Topic>
        rowKey="name"
        size="small"
        loading={topics.query.isLoading}
        dataSource={visibleTopics}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          {
            title: 'Topic',
            dataIndex: 'name',
            sorter: (a, b) => a.name.localeCompare(b.name),
            render: (name: string, topic) => (
              <>
                <Link to={`${encodeURIComponent(cluster)}/${encodeURIComponent(name)}`}>{name}</Link>
                {topic.internal && <Tag style={{ marginLeft: 8 }}>internal</Tag>}
              </>
            ),
          },
          {
            title: 'Partitions',
            align: 'right',
            sorter: (a, b) => a.partitions.length - b.partitions.length,
            render: (_: unknown, topic) => topic.partitions.length,
          },
          {
            title: 'Messages ≈',
            align: 'right',
            sorter: (a, b) => messageCount(a) - messageCount(b),
            render: (_: unknown, topic) => messageCount(topic).toLocaleString(),
          },
        ]}
      />
    </Space>
  );
}
