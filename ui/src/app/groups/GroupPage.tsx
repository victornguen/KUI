import { DeleteOutlined, RollbackOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Descriptions, Popconfirm, Space, Table, Tag, Tooltip, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';

import { deleteGroup, fetchGroup } from '../api/kafka-api';
import { MetricChart } from '../cluster/MetricChart';
import type { GroupOffset } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { ResetOffsetsModal } from './ResetOffsetsModal';
import { GroupState, Lag } from './state';

export function GroupPage() {
  const { cluster, can } = useCluster();
  const { group = '' } = useParams();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [resetTopic, setResetTopic] = useState<string | null>(null);
  const detail = useQuery({
    queryKey: ['group', cluster, group],
    queryFn: () => fetchGroup(cluster, group),
    refetchInterval: 5_000,
  });
  const remove = useMutation({
    mutationFn: () => deleteGroup(cluster, group),
    onSuccess: () => {
      void message.success(`Group ${group} deleted`);
      void queryClient.invalidateQueries({ queryKey: ['groups', cluster] });
      navigate('..', { relative: 'path' });
    },
  });
  const data = detail.data;
  const isActive = (data?.members.length ?? 0) > 0;
  const inactiveOnly = isActive
    ? 'Kafka allows this only while the group has no members: stop its consumers first'
    : '';
  const topics = [...new Set((data?.offsets ?? []).map((offset) => offset.topic))].sort();

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Link to="..">← To consumer groups</Link>
      <Space align="center" wrap>
        <Typography.Title level={3} style={{ margin: 0 }}>
          {group}
        </Typography.Title>
        {data && <GroupState state={data.state} />}
        <span style={{ flex: 1 }} />
        {can('admin') && (
          <>
            <Tooltip title={inactiveOnly}>
              <Button
                icon={<RollbackOutlined />}
                disabled={isActive || !data}
                onClick={() => {
                  setResetTopic(topics[0] ?? '');
                }}
              >
                Reset offsets
              </Button>
            </Tooltip>
            <Tooltip title={inactiveOnly}>
              <Popconfirm
                title={`Delete group ${group}?`}
                description="Its committed offsets are deleted too."
                okButtonProps={{ danger: true }}
                okText="Delete"
                disabled={isActive || !data}
                onConfirm={() => {
                  remove.mutate();
                }}
              >
                <Button danger icon={<DeleteOutlined />} disabled={isActive || !data} loading={remove.isPending}>
                  Delete
                </Button>
              </Popconfirm>
            </Tooltip>
          </>
        )}
      </Space>
      {detail.isError && (
        <Alert type="error" showIcon message="Failed to load the group" description={detail.error.message} />
      )}
      {remove.isError && <Alert type="error" showIcon message="Failed to delete" description={remove.error.message} />}
      {data?.error && <Alert type="warning" showIcon message={data.error} />}
      {data && (
        <Descriptions size="small" column={4} bordered>
          <Descriptions.Item label="Total lag">
            <Lag lag={data.lag} />
          </Descriptions.Item>
          <Descriptions.Item label="Members">{data.members.length}</Descriptions.Item>
          <Descriptions.Item label="Assignor">{data.protocol || '—'}</Descriptions.Item>
          <Descriptions.Item label="Coordinator">broker {data.coordinator}</Descriptions.Item>
        </Descriptions>
      )}
      <MetricChart cluster={cluster} kind="group" name={group} />
      <Typography.Title level={5}>Offsets</Typography.Title>
      <Table<GroupOffset>
        rowKey={(offset) => `${offset.topic}:${String(offset.partition)}`}
        size="small"
        loading={detail.isLoading}
        dataSource={data?.offsets ?? []}
        pagination={{ pageSize: 100, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          {
            title: 'Topic',
            dataIndex: 'topic',
            render: (topic: string) => (
              <Space>
                <Link to={`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}`}>{topic}</Link>
                {can('admin') && !isActive && (
                  <Button
                    size="small"
                    type="link"
                    onClick={() => {
                      setResetTopic(topic);
                    }}
                  >
                    reset
                  </Button>
                )}
              </Space>
            ),
          },
          { title: 'Partition', dataIndex: 'partition', align: 'right' },
          {
            title: 'Committed',
            dataIndex: 'committed',
            align: 'right',
            render: (committed: number) => (committed < 0 ? '—' : committed.toLocaleString()),
          },
          { title: 'End', dataIndex: 'end', align: 'right', render: (end: number) => end.toLocaleString() },
          { title: 'Lag', dataIndex: 'lag', align: 'right', render: (lag: number) => <Lag lag={lag} /> },
          { title: 'Consumer', dataIndex: 'member', render: (member?: string) => member ?? '—' },
          { title: '', dataIndex: 'error', render: (error?: string) => error && <Tag color="red">{error}</Tag> },
        ]}
      />
      <Typography.Title level={5}>Members</Typography.Title>
      <Table
        rowKey="id"
        size="small"
        dataSource={data?.members ?? []}
        pagination={false}
        locale={{ emptyText: 'No active members' }}
        columns={[
          { title: 'Client ID', dataIndex: 'clientId' },
          { title: 'Host', dataIndex: 'host' },
          { title: 'Member ID', dataIndex: 'id', ellipsis: true },
          {
            title: 'Assigned',
            dataIndex: 'assigned',
            render: (assigned: Record<string, number[]>) =>
              Object.entries(assigned).map(([topic, partitions]) => (
                <Tag key={topic}>
                  {topic}: {partitions.join(', ')}
                </Tag>
              )),
          },
        ]}
      />
      {resetTopic !== null && (
        <ResetOffsetsModal
          cluster={cluster}
          group={group}
          topics={topics}
          initialTopic={resetTopic}
          onClose={() => {
            setResetTopic(null);
          }}
        />
      )}
    </Space>
  );
}
