import { PlusOutlined } from '@ant-design/icons';
import { useQuery } from '@tanstack/react-query';
import { Alert, Button, Input, Space, Table, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';

import { fetchSubjects } from '../api/kafka-api';
import type { Subject } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { RegisterSchemaModal } from './RegisterSchemaModal';
import { SchemaType } from './SchemaType';

export function SchemasPage() {
  const { cluster, can } = useCluster();
  const navigate = useNavigate();
  const [search, setSearch] = useState('');
  const [isCreating, setIsCreating] = useState(false);
  const subjects = useQuery({ queryKey: ['schemas', cluster], queryFn: () => fetchSubjects(cluster) });
  const visible = (subjects.data ?? []).filter((subject) =>
    subject.name.toLowerCase().includes(search.trim().toLowerCase())
  );

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Typography.Title level={3}>Schemas</Typography.Title>
      {subjects.isError && (
        <Alert type="error" showIcon message="Failed to load schemas" description={subjects.error.message} />
      )}
      <Space>
        <Input
          allowClear
          aria-label="Search subjects"
          placeholder="Search by subject"
          style={{ width: 280 }}
          value={search}
          onChange={(event) => {
            setSearch(event.target.value);
          }}
        />
        {can('admin') && (
          <Button
            icon={<PlusOutlined />}
            onClick={() => {
              setIsCreating(true);
            }}
          >
            New subject
          </Button>
        )}
      </Space>
      <Table<Subject>
        rowKey="name"
        size="small"
        loading={subjects.isLoading}
        dataSource={visible}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          {
            title: 'Subject',
            dataIndex: 'name',
            sorter: (a, b) => a.name.localeCompare(b.name),
            render: (name: string, subject) => (
              <Space>
                <Link to={encodeURIComponent(name)}>{name}</Link>
                {subject.error && <Typography.Text type="danger">{subject.error}</Typography.Text>}
              </Space>
            ),
          },
          { title: 'Type', dataIndex: 'type', render: (type: string) => <SchemaType type={type} /> },
          { title: 'Latest version', dataIndex: 'version', align: 'right' },
          { title: 'Schema ID', dataIndex: 'id', align: 'right' },
        ]}
      />
      {isCreating && (
        <RegisterSchemaModal
          cluster={cluster}
          onClose={() => {
            setIsCreating(false);
          }}
          onRegistered={(subject) => {
            setIsCreating(false);
            void subjects.refetch();
            navigate(encodeURIComponent(subject));
          }}
        />
      )}
    </Space>
  );
}
