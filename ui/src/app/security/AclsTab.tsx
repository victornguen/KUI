import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Form, Input, Modal, Popconfirm, Select, Space, Table, Tag } from 'antd';
import { useState } from 'react';

import { createAcl, deleteAcl, fetchAcls } from '../api/kafka-api';
import type { Acl } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';

const RESOURCES = ['TOPIC', 'GROUP', 'CLUSTER', 'TRANSACTIONAL_ID', 'DELEGATION_TOKEN'];
const OPERATIONS = [
  'ALL',
  'READ',
  'WRITE',
  'CREATE',
  'DELETE',
  'ALTER',
  'DESCRIBE',
  'CLUSTER_ACTION',
  'DESCRIBE_CONFIGS',
  'ALTER_CONFIGS',
  'IDEMPOTENT_WRITE',
];
const options = (values: string[]) => values.map((value) => ({ value, label: value }));
const aclKey = (acl: Acl) =>
  [acl.principal, acl.host, acl.resourceType, acl.resourceName, acl.pattern, acl.operation, acl.permission].join('|');

export function AclsTab() {
  const { cluster, can } = useCluster();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [search, setSearch] = useState('');
  const [isCreating, setIsCreating] = useState(false);
  const [form] = Form.useForm<Acl>();
  const resourceType = Form.useWatch('resourceType', form) as string | undefined;
  const acls = useQuery({ queryKey: ['acls', cluster], queryFn: () => fetchAcls(cluster) });
  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ['acls', cluster] });
  };
  const create = useMutation({
    mutationFn: (acl: Acl) => createAcl(cluster, acl),
    onSuccess: () => {
      void message.success('ACL created');
      setIsCreating(false);
      form.resetFields();
      refresh();
    },
  });
  const remove = useMutation({
    mutationFn: (acl: Acl) => deleteAcl(cluster, acl),
    onSuccess: () => {
      void message.success('ACL deleted');
      refresh();
    },
  });
  const needle = search.trim().toLowerCase();
  const visible = (acls.data?.items ?? []).filter((acl) =>
    `${acl.principal} ${acl.resourceName}`.toLowerCase().includes(needle)
  );

  if (acls.data && !acls.data.enabled) {
    return (
      <Alert
        type="info"
        showIcon
        message="ACLs are off"
        description="The brokers run without an authorizer (authorizer.class.name), so every client may do everything."
      />
    );
  }
  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      {acls.isError && <Alert type="error" showIcon message="Failed to load ACLs" description={acls.error.message} />}
      {remove.isError && <Alert type="error" showIcon message="Not deleted" description={remove.error.message} />}
      <Space>
        <Input
          allowClear
          aria-label="Search ACLs"
          placeholder="Search by principal or resource"
          style={{ width: 300 }}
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
            New ACL
          </Button>
        )}
      </Space>
      <Table<Acl>
        rowKey={aclKey}
        size="small"
        loading={acls.isLoading}
        dataSource={visible}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          { title: 'Principal', dataIndex: 'principal', sorter: (a, b) => a.principal.localeCompare(b.principal) },
          {
            title: 'Resource',
            render: (_: unknown, acl) => (
              <Space size={4}>
                <Tag>{acl.resourceType}</Tag>
                {acl.resourceName}
                {acl.pattern === 'PREFIXED' && <Tag color="purple">prefix</Tag>}
              </Space>
            ),
          },
          { title: 'Operation', dataIndex: 'operation' },
          {
            title: 'Permission',
            dataIndex: 'permission',
            render: (permission: string) => (
              <Tag color={permission === 'ALLOW' ? 'success' : 'error'}>{permission}</Tag>
            ),
          },
          { title: 'Host', dataIndex: 'host' },
          ...(can('admin')
            ? [
                {
                  width: 56,
                  render: (_: unknown, acl: Acl) => (
                    <Popconfirm
                      title="Delete this ACL?"
                      okButtonProps={{ danger: true }}
                      okText="Delete"
                      onConfirm={() => {
                        remove.mutate(acl);
                      }}
                    >
                      <Button size="small" danger aria-label="Delete ACL" icon={<DeleteOutlined />} />
                    </Popconfirm>
                  ),
                },
              ]
            : []),
        ]}
      />
      <Modal
        open={isCreating}
        title="New ACL"
        okText="Create"
        confirmLoading={create.isPending}
        onOk={() => {
          form.submit();
        }}
        onCancel={() => {
          setIsCreating(false);
        }}
      >
        <Form<Acl>
          form={form}
          layout="vertical"
          initialValues={{
            principal: 'User:',
            host: '*',
            resourceType: 'TOPIC',
            resourceName: '',
            pattern: 'LITERAL',
            operation: 'READ',
            permission: 'ALLOW',
          }}
          onFinish={(acl) => {
            create.mutate({ ...acl, resourceName: acl.resourceType === 'CLUSTER' ? '' : acl.resourceName });
          }}
        >
          <Form.Item
            name="principal"
            label="Principal"
            rules={[{ required: true, pattern: /^[^:]+:.+$/, message: 'Type:name, e.g. User:alice' }]}
          >
            <Input />
          </Form.Item>
          <Space align="start">
            <Form.Item name="resourceType" label="Resource">
              <Select style={{ width: 180 }} options={options(RESOURCES)} />
            </Form.Item>
            {resourceType !== 'CLUSTER' && (
              <>
                <Form.Item
                  name="resourceName"
                  label="Name"
                  rules={[{ required: true, message: 'Enter a name, or * for all' }]}
                >
                  <Input style={{ width: 160 }} />
                </Form.Item>
                <Form.Item name="pattern" label="Match">
                  <Select
                    style={{ width: 110 }}
                    options={[
                      { value: 'LITERAL', label: 'exact' },
                      { value: 'PREFIXED', label: 'prefix' },
                    ]}
                  />
                </Form.Item>
              </>
            )}
          </Space>
          <Space align="start">
            <Form.Item name="operation" label="Operation">
              <Select style={{ width: 180 }} options={options(OPERATIONS)} />
            </Form.Item>
            <Form.Item name="permission" label="Permission">
              <Select style={{ width: 110 }} options={options(['ALLOW', 'DENY'])} />
            </Form.Item>
            <Form.Item name="host" label="Host">
              <Input style={{ width: 110 }} />
            </Form.Item>
          </Space>
        </Form>
        {create.isError && <Alert type="error" showIcon message="Not created" description={create.error.message} />}
      </Modal>
    </Space>
  );
}
