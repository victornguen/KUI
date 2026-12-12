import { PlusOutlined, WarningOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Input, Space, Switch, Table, Tag, Tooltip, Typography } from 'antd';
import { useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';

import { formatBytes } from '@/shared/format/bytes';
import { formatRate } from '@/shared/format/number';

import { fetchMetrics, fetchTopics } from '../api/kafka-api';
import type { Topic } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { CreateTopicModal } from './CreateTopicModal';

export function messageCount(topic: Topic): number {
  return topic.partitions.reduce((sum, partition) => sum + partition.high - partition.low, 0);
}

export function TopicsPage() {
  const { cluster, can } = useCluster();
  const [params, setParams] = useSearchParams();
  const search = params.get('q') ?? '';
  const showInternal = params.get('internal') === '1';
  const [isCreating, setIsCreating] = useState(false);
  const topics = useQuery({ queryKey: ['topics', cluster], queryFn: () => fetchTopics(cluster) });
  const metrics = useQuery({
    queryKey: ['metrics', cluster],
    queryFn: () => fetchMetrics(cluster),
    refetchInterval: 30_000,
  });
  const rates = metrics.data?.enabled && metrics.data.times.length > 0 ? metrics.data.topicRates : null;
  const rateOf = (topic: Topic) => rates?.[topic.name] ?? 0;
  const visibleTopics = (topics.data ?? []).filter(
    (topic) => (showInternal || !topic.internal) && topic.name.toLowerCase().includes(search.trim().toLowerCase())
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
      {topics.isError && (
        <Alert type="error" showIcon message="Failed to load topics" description={topics.error.message} />
      )}
      <Space wrap>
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
        <Switch
          checked={showInternal}
          onChange={(checked) => {
            update('internal', checked ? '1' : '');
          }}
        />
        <span>Show internal</span>
        {can('admin') && (
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={() => {
              setIsCreating(true);
            }}
          >
            Create topic
          </Button>
        )}
      </Space>
      <Table<Topic>
        rowKey="name"
        size="small"
        loading={topics.isLoading}
        dataSource={visibleTopics}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          {
            title: 'Topic',
            dataIndex: 'name',
            sorter: (a, b) => a.name.localeCompare(b.name),
            render: (name: string, topic) => (
              <>
                <Link to={encodeURIComponent(name)}>{name}</Link>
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
            title: 'Replicas',
            align: 'right',
            dataIndex: 'replicationFactor',
            render: (factor: number, topic) =>
              topic.underReplicated > 0 ? (
                <Tooltip title={`${String(topic.underReplicated)} under-replicated partitions`}>
                  <Tag color="warning" icon={<WarningOutlined />}>
                    {factor}
                  </Tag>
                </Tooltip>
              ) : (
                factor
              ),
          },
          {
            title: 'Messages ≈',
            align: 'right',
            sorter: (a, b) => messageCount(a) - messageCount(b),
            render: (_: unknown, topic) => messageCount(topic).toLocaleString(),
          },
          ...(rates
            ? [
                {
                  title: 'Msg/s',
                  align: 'right' as const,
                  sorter: (a: Topic, b: Topic) => rateOf(a) - rateOf(b),
                  render: (_: unknown, topic: Topic) => formatRate(rateOf(topic)),
                },
              ]
            : []),
          {
            title: 'Size',
            align: 'right',
            dataIndex: 'size',
            sorter: (a, b) => a.size - b.size,
            render: (size: number) => formatBytes(size),
          },
        ]}
      />
      {isCreating && (
        <CreateTopicModal
          cluster={cluster}
          onClose={() => {
            setIsCreating(false);
          }}
        />
      )}
    </Space>
  );
}
