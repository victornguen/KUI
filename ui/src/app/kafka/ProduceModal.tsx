import { MinusCircleOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation } from '@tanstack/react-query';
import { Alert, App, Button, Checkbox, Form, Input, Modal, Segmented, Select, Space, Spin } from 'antd';
import { lazy, Suspense, useState } from 'react';

import type { CodeEditorProps, EditorMode } from '@/shared/ui/CodeEditor';

import { produceMessage, type ProduceRequest } from '../api/kafka-api';
import type { Topic } from '../api/schemas';

// ACE weighs a few hundred KB: load it only when the dialog opens.
const CodeEditor = lazy(() => import('@/shared/ui/CodeEditor'));

/** Form.Item passes value/onChange to its direct child, so Suspense lives inside. */
function LazyCodeEditor(props: CodeEditorProps) {
  return (
    <Suspense fallback={<Spin />}>
      <CodeEditor {...props} />
    </Suspense>
  );
}

const MODES: { value: EditorMode; label: string }[] = [
  { value: 'json', label: 'JSON' },
  { value: 'xml', label: 'XML' },
  { value: 'text', label: 'Text' },
];

function jsonError(text: string): string | null {
  try {
    JSON.parse(text);
    return null;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

interface ProduceValues {
  topic: string;
  partition?: number;
  key?: string;
  value?: string;
  tombstone?: boolean;
  headers?: { key: string; value?: string }[];
}

/** A message to start from, for "edit and resend". */
export interface ProduceDraft {
  key?: string | undefined;
  value?: string | null | undefined;
  headers?: { key: string; value: string }[];
  /** Shown above the form, e.g. which headers were left out. */
  note?: string | undefined;
}

interface ProduceModalProps {
  cluster: string;
  topic: string;
  /** Topics that can be picked as the target. */
  topics: Topic[];
  draft?: ProduceDraft | undefined;
  onClose: () => void;
  onProduced: (topic: string) => void;
}

function initialMode(value: string | null | undefined): EditorMode {
  const text = value?.trim() ?? '';
  if (text.startsWith('<')) return 'xml';
  return text === '' || jsonError(text) === null ? 'json' : 'text';
}

function pretty(value: string | null | undefined): string | undefined {
  if (value === null || value === undefined) return undefined;
  return jsonError(value) === null && /^\s*[[{]/.test(value) ? JSON.stringify(JSON.parse(value), null, 2) : value;
}

/** Mounted only while open, so every opening starts from the draft or an empty form. */
export function ProduceModal({ cluster, topic, topics, draft, onClose, onProduced }: ProduceModalProps) {
  const [form] = Form.useForm<ProduceValues>();
  const isTombstone = Form.useWatch('tombstone', form) === true;
  const target = (Form.useWatch('topic', form) as string | undefined) ?? topic;
  const [mode, setMode] = useState<EditorMode>(() => initialMode(draft?.value));
  const { message } = App.useApp();
  const produce = useMutation({
    mutationFn: ({ topic: to, ...request }: ProduceRequest & { topic: string }) => produceMessage(cluster, to, request),
    onSuccess: (result, request) => {
      void message.success(
        `Produced to ${request.topic}, partition ${String(result.partition)} at offset ${String(result.offset)}`
      );
      onProduced(request.topic);
    },
  });
  const partitionOptions = (topics.find((item) => item.name === target)?.partitions ?? []).map((partition) => ({
    value: partition.id,
    label: partition.id,
  }));

  const format = () => {
    const text = form.getFieldValue('value') as string | undefined;
    if (text && jsonError(text) === null) form.setFieldValue('value', JSON.stringify(JSON.parse(text), null, 2));
    else void form.validateFields(['value']);
  };

  return (
    <Modal
      title={draft ? 'Edit and resend' : `Produce to ${topic}`}
      open
      width={900}
      okText="Produce"
      confirmLoading={produce.isPending}
      onOk={() => {
        form.submit();
      }}
      onCancel={onClose}
    >
      <Form<ProduceValues>
        form={form}
        layout="vertical"
        initialValues={{
          topic,
          key: draft?.key,
          value: pretty(draft?.value),
          tombstone: draft?.value === null,
          headers: draft?.headers,
        }}
        onFinish={(values) => {
          produce.mutate({
            topic: values.topic,
            partition: values.partition ?? null,
            key: values.key?.length ? values.key : null,
            value: values.tombstone ? null : (values.value ?? ''),
            headers: (values.headers ?? []).map((header) => ({ key: header.key, value: header.value ?? '' })),
          });
        }}
      >
        {draft?.note && <Alert style={{ marginBottom: 16 }} type="info" showIcon message={draft.note} />}
        <Space size="middle" style={{ display: 'flex' }} align="start">
          <Form.Item name="topic" label="Topic" rules={[{ required: true }]}>
            <Select
              showSearch
              style={{ width: 320 }}
              options={topics.filter((item) => !item.internal).map((item) => ({ value: item.name, label: item.name }))}
              onChange={() => {
                form.setFieldValue('partition', undefined);
              }}
            />
          </Form.Item>
          <Form.Item
            name="partition"
            label="Partition"
            tooltip="Empty: picked by the key, or spread evenly without a key"
          >
            <Select allowClear placeholder="By key" style={{ width: 140 }} options={partitionOptions} />
          </Form.Item>
        </Space>
        <Form.Item name="key" label="Key" tooltip="Empty: no key">
          <Input placeholder="optional" />
        </Form.Item>
        <Form.Item
          label={
            <Space>
              Value
              <Segmented<EditorMode>
                size="small"
                options={MODES}
                value={mode}
                onChange={(next) => {
                  setMode(next);
                  form.setFields([{ name: 'value', errors: [] }]);
                }}
              />
              {mode === 'json' && (
                <Button size="small" disabled={isTombstone} onClick={format}>
                  Format
                </Button>
              )}
            </Space>
          }
        >
          <Form.Item
            noStyle
            name="value"
            rules={[
              {
                validator: (_, value: string | undefined) => {
                  const error = mode === 'json' && !isTombstone && value?.trim() ? jsonError(value) : null;
                  return error === null
                    ? Promise.resolve()
                    : Promise.reject(new Error(`Invalid JSON: ${error}. Switch to Text to send it as is.`));
                },
              },
            ]}
          >
            <LazyCodeEditor mode={mode} readOnly={isTombstone} ariaLabel="Value" />
          </Form.Item>
        </Form.Item>
        <Form.Item name="tombstone" valuePropName="checked">
          <Checkbox>Null value (tombstone)</Checkbox>
        </Form.Item>
        <Form.List name="headers">
          {(fields, { add, remove }) => (
            <>
              {fields.map((field) => (
                <Space key={field.key} align="baseline" style={{ display: 'flex' }}>
                  <Form.Item name={[field.name, 'key']} rules={[{ required: true, message: 'Header name' }]}>
                    <Input placeholder="Header" aria-label="Header name" style={{ width: 240 }} />
                  </Form.Item>
                  <Form.Item name={[field.name, 'value']}>
                    <Input placeholder="Value" aria-label="Header value" style={{ width: 520 }} />
                  </Form.Item>
                  <MinusCircleOutlined
                    aria-label="Remove header"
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
                Add header
              </Button>
            </>
          )}
        </Form.List>
      </Form>
      {produce.isError && (
        <Alert
          style={{ marginTop: 16 }}
          type="error"
          showIcon
          message="Failed to produce"
          description={produce.error.message}
        />
      )}
    </Modal>
  );
}
