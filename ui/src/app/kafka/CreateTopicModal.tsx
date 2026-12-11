import { MinusCircleOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { Alert, App, AutoComplete, Button, Form, Input, InputNumber, Modal, Space } from 'antd';
import { useNavigate } from 'react-router-dom';

import { createTopic } from '../api/kafka-api';

/** Settings people change most often; any other Kafka topic setting can be typed. */
export const COMMON_SETTINGS = [
  'cleanup.policy',
  'retention.ms',
  'retention.bytes',
  'min.insync.replicas',
  'max.message.bytes',
  'segment.bytes',
  'segment.ms',
  'compression.type',
  'message.timestamp.type',
  'delete.retention.ms',
  'min.compaction.lag.ms',
].map((value) => ({ value }));

interface Values {
  name: string;
  partitions: number;
  replicationFactor?: number;
  configs?: { name: string; value: string }[];
}

export function CreateTopicModal({ cluster, onClose }: { cluster: string; onClose: () => void }) {
  const [form] = Form.useForm<Values>();
  const { message } = App.useApp();
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const create = useMutation({
    mutationFn: (values: Values) =>
      createTopic(cluster, {
        name: values.name.trim(),
        partitions: values.partitions,
        replicationFactor: values.replicationFactor ?? -1,
        configs: Object.fromEntries((values.configs ?? []).map((config) => [config.name, config.value])),
      }),
    onSuccess: (_, values) => {
      void message.success(`Topic ${values.name} created`);
      void queryClient.invalidateQueries({ queryKey: ['topics', cluster] });
      navigate(`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(values.name.trim())}`);
    },
  });

  return (
    <Modal
      title="Create topic"
      open
      okText="Create"
      confirmLoading={create.isPending}
      onOk={form.submit}
      onCancel={onClose}
    >
      <Form<Values>
        form={form}
        layout="vertical"
        initialValues={{ partitions: 3 }}
        onFinish={(values) => {
          create.mutate(values);
        }}
      >
        <Form.Item
          name="name"
          label="Name"
          rules={[
            { required: true, message: 'Enter a name' },
            { pattern: /^[a-zA-Z0-9._-]{1,249}$/, message: 'Letters, digits, dots, underscores and dashes, up to 249' },
          ]}
        >
          <Input placeholder="orders.v1" />
        </Form.Item>
        <Space size="large">
          <Form.Item name="partitions" label="Partitions" rules={[{ required: true }]}>
            <InputNumber min={1} max={10000} />
          </Form.Item>
          <Form.Item name="replicationFactor" label="Replication factor" tooltip="Empty: the broker default">
            <InputNumber min={1} max={32} placeholder="default" />
          </Form.Item>
        </Space>
        <Form.List name="configs">
          {(fields, { add, remove }) => (
            <>
              {fields.map((field) => (
                <Space key={field.key} align="baseline" style={{ display: 'flex' }}>
                  <Form.Item name={[field.name, 'name']} rules={[{ required: true, message: 'Setting' }]}>
                    <AutoComplete
                      options={COMMON_SETTINGS}
                      placeholder="retention.ms"
                      aria-label="Setting name"
                      style={{ width: 220 }}
                    />
                  </Form.Item>
                  <Form.Item name={[field.name, 'value']} rules={[{ required: true, message: 'Value' }]}>
                    <Input placeholder="604800000" aria-label="Setting value" style={{ width: 200 }} />
                  </Form.Item>
                  <MinusCircleOutlined
                    aria-label="Remove setting"
                    onClick={() => {
                      remove(field.name);
                    }}
                  />
                </Space>
              ))}
              <Button
                type="dashed"
                icon={<PlusOutlined />}
                onClick={() => {
                  add();
                }}
              >
                Add setting
              </Button>
            </>
          )}
        </Form.List>
      </Form>
      {create.isError && (
        <Alert
          style={{ marginTop: 16 }}
          type="error"
          showIcon
          message="Failed to create"
          description={create.error.message}
        />
      )}
    </Modal>
  );
}
