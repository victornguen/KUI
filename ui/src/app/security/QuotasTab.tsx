import { DeleteOutlined, EditOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert,
  App,
  Button,
  Checkbox,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Radio,
  Space,
  Table,
  Tag,
} from 'antd';
import { useState } from 'react';

import { fetchQuotas, setQuota } from '../api/kafka-api';
import type { Quota, QuotaEntity } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { formatBytes } from '@/shared/format/bytes';

const clientLimits = [
  { key: 'producer_byte_rate', label: 'Produce, bytes/s' },
  { key: 'consumer_byte_rate', label: 'Fetch, bytes/s' },
  { key: 'request_percentage', label: 'Request time, % of a broker thread' },
  { key: 'controller_mutation_rate', label: 'Topic and partition changes per second' },
];
const ipLimits = [{ key: 'connection_creation_rate', label: 'New connections per second' }];

interface Part {
  name?: string | undefined;
  isDefault?: boolean | undefined;
}

interface Values {
  kind: 'client' | 'ip';
  user: Part;
  client: Part;
  ip: Part;
  limits: Record<string, number | null | undefined>;
}

export function entityLabel(entity: QuotaEntity[]) {
  return entity.map((part) => `${part.type}=${part.default ? '<default>' : (part.name ?? '')}`).join(', ');
}

function limitLabel(key: string, value: number) {
  if (key.endsWith('_byte_rate')) return `${key} ${formatBytes(value)}/s`;
  if (key === 'request_percentage') return `${key} ${String(value)}%`;
  return `${key} ${String(value)}`;
}

function partOf(entity: QuotaEntity[], type: QuotaEntity['type']): Part {
  const part = entity.find((item) => item.type === type);
  return part ? { name: part.name, isDefault: part.default } : {};
}

function toEntity(type: QuotaEntity['type'], part: Part): QuotaEntity[] {
  if (part.isDefault) return [{ type, default: true }];
  const name = part.name?.trim();
  return name ? [{ type, name }] : [];
}

export function QuotasTab() {
  const { cluster, can } = useCluster();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  /** null: closed; a quota: editing it; 'new': a new one. */
  const [editing, setEditing] = useState<Quota | 'new' | null>(null);
  const [form] = Form.useForm<Values>();
  const kind = Form.useWatch('kind', form);
  const quotas = useQuery({ queryKey: ['quotas', cluster], queryFn: () => fetchQuotas(cluster) });
  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ['quotas', cluster] });
  };
  const save = useMutation({
    mutationFn: ({ entity, values }: { entity: QuotaEntity[]; values: Record<string, number | null> }) =>
      setQuota(cluster, entity, values),
    onSuccess: () => {
      void message.success('Quota saved');
      setEditing(null);
      refresh();
    },
  });
  const remove = useMutation({
    mutationFn: (quota: Quota) =>
      setQuota(cluster, quota.entity, Object.fromEntries(Object.keys(quota.values).map((key) => [key, null]))),
    onSuccess: () => {
      void message.success('Quota deleted');
      refresh();
    },
  });
  const open = (quota: Quota | 'new') => {
    const entity = quota === 'new' ? [] : quota.entity;
    form.resetFields();
    form.setFieldsValue({
      kind: entity.some((part) => part.type === 'ip') ? 'ip' : 'client',
      user: partOf(entity, 'user'),
      client: partOf(entity, 'client-id'),
      ip: partOf(entity, 'ip'),
      limits: quota === 'new' ? {} : quota.values,
    });
    setEditing(quota);
  };
  const submit = (values: Values) => {
    const entity =
      values.kind === 'ip'
        ? toEntity('ip', values.ip)
        : [...toEntity('user', values.user), ...toEntity('client-id', values.client)];
    if (entity.length === 0) {
      void message.error(values.kind === 'ip' ? 'Enter an IP or choose the default' : 'Enter a user or a client ID');
      return;
    }
    const before = editing && editing !== 'new' ? editing.values : {};
    const limits: Record<string, number | null> = {};
    for (const { key } of values.kind === 'ip' ? ipLimits : clientLimits) {
      const value = values.limits[key];
      if (typeof value === 'number') limits[key] = value;
      else if (key in before) limits[key] = null;
    }
    if (Object.keys(limits).length === 0) {
      void message.error('Set at least one limit');
      return;
    }
    save.mutate({ entity, values: limits });
  };
  const isNew = editing === 'new';
  const namePart = (field: 'user' | 'client' | 'ip', label: string) => (
    <Form.Item label={label} style={{ marginBottom: 12 }}>
      <Form.Item name={[field, 'name']} noStyle>
        <Input disabled={!isNew} placeholder={field === 'ip' ? 'e.g. 10.0.0.5' : 'any name'} />
      </Form.Item>
      <Form.Item name={[field, 'isDefault']} valuePropName="checked" noStyle>
        <Checkbox disabled={!isNew} style={{ marginTop: 4 }}>
          Default for every {label.toLowerCase()} without its own quota
        </Checkbox>
      </Form.Item>
    </Form.Item>
  );

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      {quotas.isError && (
        <Alert type="error" showIcon message="Failed to load quotas" description={quotas.error.message} />
      )}
      {remove.isError && <Alert type="error" showIcon message="Not deleted" description={remove.error.message} />}
      {can('admin') && (
        <Button
          icon={<PlusOutlined />}
          style={{ alignSelf: 'flex-start' }}
          onClick={() => {
            open('new');
          }}
        >
          New quota
        </Button>
      )}
      <Table<Quota>
        rowKey={(quota) => entityLabel(quota.entity)}
        size="small"
        loading={quotas.isLoading}
        dataSource={quotas.data ?? []}
        locale={{ emptyText: 'No client quotas: clients are not throttled' }}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        columns={[
          { title: 'Applies to', render: (_: unknown, quota) => entityLabel(quota.entity) },
          {
            title: 'Limits',
            render: (_: unknown, quota) =>
              Object.entries(quota.values).map(([key, value]) => <Tag key={key}>{limitLabel(key, value)}</Tag>),
          },
          ...(can('admin')
            ? [
                {
                  width: 140,
                  render: (_: unknown, quota: Quota) => (
                    <Space size={4}>
                      <Button
                        size="small"
                        icon={<EditOutlined />}
                        onClick={() => {
                          open(quota);
                        }}
                      >
                        Edit
                      </Button>
                      <Popconfirm
                        title={`Delete the quota of ${entityLabel(quota.entity)}?`}
                        description="Its clients are no longer throttled by it."
                        okButtonProps={{ danger: true }}
                        okText="Delete"
                        onConfirm={() => {
                          remove.mutate(quota);
                        }}
                      >
                        <Button
                          size="small"
                          danger
                          aria-label={`Delete the quota of ${entityLabel(quota.entity)}`}
                          icon={<DeleteOutlined />}
                        />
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
        title={isNew ? 'New quota' : `Quota of ${editing ? entityLabel(editing.entity) : ''}`}
        okText="Save"
        confirmLoading={save.isPending}
        onOk={() => {
          form.submit();
        }}
        onCancel={() => {
          setEditing(null);
        }}
      >
        <Form<Values> form={form} layout="vertical" onFinish={submit}>
          <Form.Item name="kind" label="Throttle by">
            <Radio.Group
              disabled={!isNew}
              options={[
                { value: 'client', label: 'User and client ID' },
                { value: 'ip', label: 'IP address' },
              ]}
            />
          </Form.Item>
          {kind === 'ip' ? (
            namePart('ip', 'IP')
          ) : (
            <>
              {namePart('user', 'User')}
              {namePart('client', 'Client ID')}
            </>
          )}
          {(kind === 'ip' ? ipLimits : clientLimits).map(({ key, label }) => (
            <Form.Item key={key} name={['limits', key]} label={label} style={{ marginBottom: 12 }}>
              <InputNumber min={0} style={{ width: 240 }} placeholder="no limit" />
            </Form.Item>
          ))}
        </Form>
        {save.isError && <Alert type="error" showIcon message="Not saved" description={save.error.message} />}
      </Modal>
    </Space>
  );
}
