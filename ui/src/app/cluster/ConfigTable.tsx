import { Input, Space, Switch, Table, Tag } from 'antd';
import { type ReactNode, useState } from 'react';

import type { ConfigEntry } from '../api/schemas';

interface ConfigTableProps {
  items: ConfigEntry[];
  loading?: boolean;
  /** Extra column, e.g. edit buttons. */
  action?: (entry: ConfigEntry) => ReactNode;
}

/** Settings of a topic or broker; by default only the ones that differ from Kafka's defaults. */
export function ConfigTable({ items, loading = false, action }: ConfigTableProps) {
  const [search, setSearch] = useState('');
  const [showAll, setShowAll] = useState(false);
  const visible = items.filter(
    (entry) => (showAll || !entry.isDefault) && entry.name.toLowerCase().includes(search.trim().toLowerCase())
  );

  return (
    <Space direction="vertical" style={{ width: '100%' }}>
      <Space>
        <Input
          allowClear
          aria-label="Search settings"
          placeholder="Search settings"
          style={{ width: 280 }}
          value={search}
          onChange={(event) => {
            setSearch(event.target.value);
          }}
        />
        <Switch checked={showAll} onChange={setShowAll} />
        <span>Show defaults</span>
      </Space>
      <Table<ConfigEntry>
        rowKey="name"
        size="small"
        loading={loading}
        dataSource={visible}
        pagination={{ pageSize: 100, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          { title: 'Setting', dataIndex: 'name', width: 320 },
          {
            title: 'Value',
            dataIndex: 'value',
            render: (value: string, entry) =>
              entry.sensitive ? <Tag>sensitive</Tag> : <code style={{ wordBreak: 'break-all' }}>{value}</code>,
          },
          {
            title: 'Source',
            dataIndex: 'source',
            width: 260,
            render: (source: string, entry) => <Tag color={entry.isDefault ? 'default' : 'blue'}>{source}</Tag>,
          },
          ...(action ? [{ width: 120, render: (_: unknown, entry: ConfigEntry) => action(entry) }] : []),
        ]}
      />
    </Space>
  );
}
