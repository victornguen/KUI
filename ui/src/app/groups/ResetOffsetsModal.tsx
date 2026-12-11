import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Form, Input, InputNumber, Modal, Radio, Select } from 'antd';

import { fetchTopics, type OffsetReset, resetOffsets } from '../api/kafka-api';

interface Values {
  topic: string;
  partitions?: number[];
  to: OffsetReset['to'];
  offset?: number;
  timestamp?: string;
}

interface ResetOffsetsModalProps {
  cluster: string;
  group: string;
  /** Topics the group has offsets for; any topic of the cluster can be picked. */
  topics: string[];
  initialTopic: string;
  onClose: () => void;
}

export function ResetOffsetsModal({ cluster, group, topics, initialTopic, onClose }: ResetOffsetsModalProps) {
  const [form] = Form.useForm<Values>();
  const { message } = App.useApp();
  const queryClient = useQueryClient();
  const allTopics = useQuery({ queryKey: ['topics', cluster], queryFn: () => fetchTopics(cluster) });
  const topic = (Form.useWatch('topic', form) as string | undefined) ?? initialTopic;
  const to = Form.useWatch('to', form);
  const partitionOptions = (allTopics.data?.find((item) => item.name === topic)?.partitions ?? []).map((partition) => ({
    value: partition.id,
    label: partition.id,
  }));
  const reset = useMutation({
    mutationFn: (values: Values) =>
      resetOffsets(cluster, group, {
        topic: values.topic,
        partitions: values.partitions ?? [],
        to: values.to,
        offset: values.offset,
        timestamp: values.timestamp ? new Date(values.timestamp).toISOString() : undefined,
      }),
    onSuccess: () => {
      void message.success('Offsets reset');
      void queryClient.invalidateQueries({ queryKey: ['group', cluster, group] });
      onClose();
    },
  });
  const known = new Set(topics);
  const topicOptions = [
    ...topics,
    ...(allTopics.data ?? []).map((item) => item.name).filter((name) => !known.has(name) && !name.startsWith('__')),
  ].map((name) => ({ value: name, label: known.has(name) ? name : `${name} (no offsets yet)` }));

  return (
    <Modal
      title={`Reset offsets of ${group}`}
      open
      okText="Reset"
      confirmLoading={reset.isPending}
      onOk={form.submit}
      onCancel={onClose}
    >
      <Form<Values>
        form={form}
        layout="vertical"
        initialValues={{ topic: initialTopic, to: 'earliest' }}
        onFinish={(values) => {
          reset.mutate(values);
        }}
      >
        <Form.Item name="topic" label="Topic" rules={[{ required: true }]}>
          <Select showSearch options={topicOptions} />
        </Form.Item>
        <Form.Item name="partitions" label="Partitions" tooltip="Empty: all partitions">
          <Select mode="multiple" allowClear placeholder="All" options={partitionOptions} />
        </Form.Item>
        <Form.Item name="to" label="Move to">
          <Radio.Group
            optionType="button"
            options={[
              { value: 'earliest', label: 'Earliest' },
              { value: 'latest', label: 'Latest' },
              { value: 'timestamp', label: 'Date & time' },
              { value: 'offset', label: 'Offset' },
              { value: 'shift', label: 'Shift by' },
            ]}
          />
        </Form.Item>
        {to === 'timestamp' && (
          <Form.Item
            name="timestamp"
            label="First message at or after"
            rules={[{ required: true, message: 'Pick a time' }]}
          >
            <Input type="datetime-local" />
          </Form.Item>
        )}
        {(to === 'offset' || to === 'shift') && (
          <Form.Item
            name="offset"
            label={to === 'offset' ? 'Offset' : 'Shift (negative goes back)'}
            rules={[{ required: true, message: 'Enter a number' }]}
          >
            <InputNumber style={{ width: 200 }} min={to === 'offset' ? 0 : Number.MIN_SAFE_INTEGER} />
          </Form.Item>
        )}
      </Form>
      <Alert
        type="info"
        showIcon
        message="Offsets outside a partition's range are clamped to its first or last offset."
      />
      {reset.isError && (
        <Alert
          style={{ marginTop: 16 }}
          type="error"
          showIcon
          message="Failed to reset"
          description={reset.error.message}
        />
      )}
    </Modal>
  );
}
