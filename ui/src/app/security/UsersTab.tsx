import { DeleteOutlined, KeyOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Form, Input, Modal, Popconfirm, Select, Space, Table, Tag } from 'antd';
import { useState } from 'react';

import { deleteScramUser, fetchScramUsers, setScramPassword } from '../api/kafka-api';
import type { ScramUser } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';

interface Values {
  user: string;
  mechanism: string;
  password: string;
}

export function UsersTab() {
  const { cluster, can } = useCluster();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  /** null: closed; '': a new user; a name: a new password for that user. */
  const [editing, setEditing] = useState<string | null>(null);
  const [form] = Form.useForm<Values>();
  const users = useQuery({ queryKey: ['scram-users', cluster], queryFn: () => fetchScramUsers(cluster) });
  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ['scram-users', cluster] });
  };
  const save = useMutation({
    mutationFn: (values: Values) =>
      setScramPassword(cluster, values.user.trim(), { mechanism: values.mechanism, password: values.password }),
    onSuccess: (_, values) => {
      void message.success(`Password set for ${values.user}`);
      setEditing(null);
      form.resetFields();
      refresh();
    },
  });
  const remove = useMutation({
    mutationFn: (user: string) => deleteScramUser(cluster, user),
    onSuccess: (_, user) => {
      void message.success(`User ${user} deleted`);
      refresh();
    },
  });
  const open = (user: string) => {
    form.setFieldsValue({ user, mechanism: 'SCRAM-SHA-512', password: '' });
    setEditing(user);
  };

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      {users.isError && (
        <Alert type="error" showIcon message="Failed to load users" description={users.error.message} />
      )}
      {remove.isError && <Alert type="error" showIcon message="Not deleted" description={remove.error.message} />}
      {can('admin') && (
        <Button
          icon={<PlusOutlined />}
          style={{ alignSelf: 'flex-start' }}
          onClick={() => {
            open('');
          }}
        >
          New user
        </Button>
      )}
      <Table<ScramUser>
        rowKey="user"
        size="small"
        loading={users.isLoading}
        dataSource={users.data ?? []}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          { title: 'User', dataIndex: 'user', sorter: (a, b) => a.user.localeCompare(b.user) },
          {
            title: 'Mechanisms',
            render: (_: unknown, user) =>
              user.mechanisms.map((item) => (
                <Tag key={item.mechanism}>{`${item.mechanism} · ${String(item.iterations)} iterations`}</Tag>
              )),
          },
          ...(can('admin')
            ? [
                {
                  width: 200,
                  render: (_: unknown, user: ScramUser) => (
                    <Space size={4}>
                      <Button
                        size="small"
                        icon={<KeyOutlined />}
                        onClick={() => {
                          open(user.user);
                        }}
                      >
                        Password
                      </Button>
                      <Popconfirm
                        title={`Delete user ${user.user}?`}
                        description="Clients logging in as this user will be refused."
                        okButtonProps={{ danger: true }}
                        okText="Delete"
                        onConfirm={() => {
                          remove.mutate(user.user);
                        }}
                      >
                        <Button size="small" danger aria-label={`Delete ${user.user}`} icon={<DeleteOutlined />} />
                      </Popconfirm>
                    </Space>
                  ),
                },
              ]
            : []),
        ]}
      />
      <Modal
        open={editing !== null}
        title={editing ? `New password for ${editing}` : 'New SCRAM user'}
        okText="Save"
        confirmLoading={save.isPending}
        onOk={() => {
          form.submit();
        }}
        onCancel={() => {
          setEditing(null);
        }}
      >
        <Form<Values>
          form={form}
          layout="vertical"
          onFinish={(values) => {
            save.mutate(values);
          }}
        >
          <Form.Item name="user" label="User" rules={[{ required: true, whitespace: true, message: 'Enter a name' }]}>
            <Input disabled={Boolean(editing)} />
          </Form.Item>
          <Form.Item name="mechanism" label="Mechanism">
            <Select
              options={[
                { value: 'SCRAM-SHA-512', label: 'SCRAM-SHA-512' },
                { value: 'SCRAM-SHA-256', label: 'SCRAM-SHA-256' },
              ]}
            />
          </Form.Item>
          <Form.Item
            name="password"
            label="Password"
            rules={[{ required: true, min: 8, message: '8 or more characters' }]}
          >
            <Input.Password autoComplete="new-password" />
          </Form.Item>
        </Form>
        {save.isError && <Alert type="error" showIcon message="Not saved" description={save.error.message} />}
      </Modal>
    </Space>
  );
}
