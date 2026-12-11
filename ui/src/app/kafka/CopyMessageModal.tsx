import { useMutation } from '@tanstack/react-query';
import { Alert, App, Form, Modal, Select, Typography } from 'antd';

import { copyMessage } from '../api/kafka-api';
import type { Topic } from '../api/schemas';

interface CopyMessageModalProps {
  cluster: string;
  topic: string;
  partition: number;
  offset: number;
  topics: Topic[];
  onClose: () => void;
  onCopied: (target: string) => void;
}

/** Copies on the server, so masked headers and binary data stay exactly as they are. */
export function CopyMessageModal({
  cluster,
  topic,
  partition,
  offset,
  topics,
  onClose,
  onCopied,
}: CopyMessageModalProps) {
  const [form] = Form.useForm<{ target: string }>();
  const { message } = App.useApp();
  const copy = useMutation({
    mutationFn: (target: string) => copyMessage(cluster, topic, partition, offset, target),
    onSuccess: (result, target) => {
      void message.success(
        `Copied to ${target}, partition ${String(result.partition)} at offset ${String(result.offset)}`
      );
      onCopied(target);
    },
  });

  return (
    <Modal
      title="Copy message"
      open
      okText="Copy"
      confirmLoading={copy.isPending}
      onOk={form.submit}
      onCancel={onClose}
    >
      <Typography.Paragraph type="secondary">
        Partition {partition}, offset {offset}: key, value and every header are copied byte for byte.
      </Typography.Paragraph>
      <Form
        form={form}
        layout="vertical"
        initialValues={{ target: topic }}
        onFinish={(values) => {
          copy.mutate(values.target);
        }}
      >
        <Form.Item name="target" label="To topic" rules={[{ required: true }]}>
          <Select
            showSearch
            options={topics.filter((item) => !item.internal).map((item) => ({ value: item.name, label: item.name }))}
          />
        </Form.Item>
      </Form>
      {copy.isError && <Alert type="error" showIcon message="Failed to copy" description={copy.error.message} />}
    </Modal>
  );
}
