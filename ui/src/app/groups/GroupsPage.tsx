import { useQuery } from '@tanstack/react-query';
import { Alert, Input, Space, Table, Tag, Typography } from 'antd';
import { useState } from 'react';
import { Link } from 'react-router-dom';

import { fetchGroups } from '../api/kafka-api';
import type { Group } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { GroupState, Lag } from './state';

export function GroupsPage() {
  const { cluster } = useCluster();
  const [search, setSearch] = useState('');
  const groups = useQuery({
    queryKey: ['groups', cluster],
    queryFn: () => fetchGroups(cluster),
    refetchInterval: 10_000,
  });
  const visible = (groups.data ?? []).filter((group) => group.name.toLowerCase().includes(search.trim().toLowerCase()));

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Typography.Title level={3}>Consumer groups</Typography.Title>
      {groups.isError && (
        <Alert type="error" showIcon message="Failed to load groups" description={groups.error.message} />
      )}
      <Input
        allowClear
        aria-label="Search groups"
        placeholder="Search by name"
        style={{ width: 280 }}
        value={search}
        onChange={(event) => {
          setSearch(event.target.value);
        }}
      />
      <Table<Group>
        rowKey="name"
        size="small"
        loading={groups.isLoading}
        dataSource={visible}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          {
            title: 'Group',
            dataIndex: 'name',
            sorter: (a, b) => a.name.localeCompare(b.name),
            render: (name: string) => <Link to={encodeURIComponent(name)}>{name}</Link>,
          },
          { title: 'State', dataIndex: 'state', render: (state: string) => <GroupState state={state} /> },
          { title: 'Members', align: 'right', render: (_: unknown, group) => group.members.length },
          {
            title: 'Topics',
            render: (_: unknown, group) =>
              Object.keys(group.topicLag)
                .sort()
                .map((topic) => <Tag key={topic}>{topic}</Tag>),
          },
          {
            title: 'Lag',
            dataIndex: 'lag',
            align: 'right',
            sorter: (a, b) => a.lag - b.lag,
            render: (lag: number) => <Lag lag={lag} />,
          },
        ]}
      />
    </Space>
  );
}
