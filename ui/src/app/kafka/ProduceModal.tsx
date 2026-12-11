import { MinusCircleOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation } from '@tanstack/react-query';
import { Alert, App, Button, Checkbox, Form, Input, Modal, Segmented, Space, Spin } from 'antd';
import { lazy, Suspense, useState } from 'react';

import type { CodeEditorProps, EditorMode } from '@/shared/ui/CodeEditor';

import { produceMessage, type ProduceRequest } from '../api/kafka-api';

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
  key?: string;
  value?: string;
  tombstone?: boolean;
  headers?: { key: string; value?: string }[];
}

interface ProduceModalProps {
  cluster: string;
  topic: string;
  onClose: () => void;
  onProduced: () => void;
}

/** Mounted only while open, so every opening starts with an empty form. */
export function ProduceModal({ cluster, topic, onClose, onProduced }: ProduceModalProps) {
  const [form] = Form.useForm<ProduceValues>();
  const isTombstone = Form.useWatch('tombstone', form) === true;
  const [mode, setMode] = useState<EditorMode>('json');
  const { message } = App.useApp();
  const produce = useMutation({
    mutationFn: (request: ProduceRequest) => produceMessage(cluster, topic, request),
    onSuccess: (result) => {
      void message.success(`Produced to partition ${String(result.partition)} at offset ${String(result.offset)}`);
      onProduced();
    },
  });

  const format = () => {
    const text = form.getFieldValue('value') as string | undefined;
    if (text && jsonError(text) === null) form.setFieldValue('value', JSON.stringify(JSON.parse(text), null, 2));
    else void form.validateFields(['value']);
  };

  return (
    <Modal
      title={`Produce to ${topic}`}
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
        onFinish={(values) => {
          produce.mutate({
            key: values.key?.length ? values.key : null,
            value: values.tombstone ? null : (values.value ?? ''),
            headers: (values.headers ?? []).map((header) => ({ key: header.key, value: header.value ?? '' })),
          });
        }}
      >
        <Form.Item name="key" label="Key" tooltip="Empty: no key, the partition is picked round-robin">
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
