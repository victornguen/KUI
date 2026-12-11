import { useMutation, useQuery } from '@tanstack/react-query';
import { Alert, App, Form, Input, Modal, Select } from 'antd';

import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import { createConnector, fetchPlugins } from '../api/kafka-api';
import { parseConfig } from './config';

interface Values {
  name: string;
  class: string;
  config: string;
}

interface Props {
  cluster: string;
  connect: string;
  onClose: () => void;
  onCreated: (name: string) => void;
}

export function CreateConnectorModal({ cluster, connect, onClose, onCreated }: Props) {
  const { message } = App.useApp();
  const [form] = Form.useForm<Values>();
  const plugins = useQuery({ queryKey: ['plugins', cluster, connect], queryFn: () => fetchPlugins(cluster, connect) });
  const create = useMutation({
    mutationFn: (values: Values) =>
      createConnector(cluster, connect, values.name.trim(), {
        ...parseConfig(values.config),
        'connector.class': values.class,
      }),
    onSuccess: (_, values) => {
      void message.success(`Connector ${values.name} created`);
      onCreated(values.name.trim());
    },
  });

  return (
    <Modal
      open
      width={720}
      title={`New connector in ${connect}`}
      okText="Create"
      confirmLoading={create.isPending}
      onOk={() => {
        form.submit();
      }}
      onCancel={onClose}
    >
      <Form<Values>
        form={form}
        layout="vertical"
        initialValues={{ name: '', config: '{\n  "tasks.max": "1",\n  "topics": ""\n}' }}
        onFinish={(values) => {
          create.mutate(values);
        }}
      >
        <Form.Item name="name" label="Name" rules={[{ required: true, whitespace: true, message: 'Enter a name' }]}>
          <Input placeholder="orders-to-s3" />
        </Form.Item>
        <Form.Item name="class" label="Connector class" rules={[{ required: true, message: 'Pick a plugin' }]}>
          <Select
            showSearch
            loading={plugins.isLoading}
            placeholder="Installed plugins"
            options={(plugins.data ?? []).map((plugin) => ({
              value: plugin.class,
              label: `${plugin.class.split('.').pop() ?? plugin.class} (${plugin.type} ${plugin.version})`,
            }))}
          />
        </Form.Item>
        <Form.Item
          name="config"
          label="Settings (JSON object of strings)"
          rules={[
            {
              validator: async (_, value: string) => {
                parseConfig(value);
                return Promise.resolve();
              },
            },
          ]}
        >
          <LazyCodeEditor mode="json" ariaLabel="Settings" height="260px" />
        </Form.Item>
      </Form>
      {plugins.isError && <Alert type="error" showIcon message="Failed to load plugins" />}
      {create.isError && <Alert type="error" showIcon message="Not created" description={create.error.message} />}
    </Modal>
  );
}
