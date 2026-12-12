import { MinusCircleOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQuery } from '@tanstack/react-query';
import { Alert, App, Button, Checkbox, Form, Input, Modal, Segmented, Select, Space } from 'antd';
import { useEffect, useState } from 'react';

import type { EditorMode } from '@/shared/ui/CodeEditor';
import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import { fetchSubject, fetchSubjects, produceMessage, type ProduceRequest, type SchemaChoice } from '../api/kafka-api';
import type { Subject, Topic, TopicFormat } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';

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
  /** Subjects to encode with; empty: send the text as is. */
  keySubject?: string;
  keyMessage?: string;
  valueSubject?: string;
  valueMessage?: string;
}

type Part = 'key' | 'value';

/** The picker value for "the format configured for the topic". */
const TOPIC_FORMAT = '@topic-format';

/** Picks the schema a key or value is encoded with, and the Protobuf message. */
function SchemaPicker({
  cluster,
  part,
  subjects,
  format,
}: {
  cluster: string;
  part: Part;
  subjects: Subject[];
  format: TopicFormat | undefined;
}) {
  const form = Form.useFormInstance<ProduceValues>();
  const subject = Form.useWatch<string | undefined>(`${part}Subject`, form);
  const info = subjects.find((item) => item.name === subject);
  const detail = useQuery({
    queryKey: ['schema', cluster, subject, undefined],
    queryFn: () => fetchSubject(cluster, subject ?? ''),
    enabled: info?.type === 'PROTOBUF',
  });
  const messages = detail.data?.messages ?? [];
  return (
    <Space size={4}>
      <Form.Item noStyle name={`${part}Subject`}>
        <Select
          size="small"
          showSearch
          aria-label={`${part === 'key' ? 'Key' : 'Value'} schema`}
          style={{ width: 300 }}
          options={[
            { value: '', label: 'No schema: send as text' },
            ...(format?.encodable ? [{ value: TOPIC_FORMAT, label: `Topic format: ${format.name}` }] : []),
            ...subjects.map((item) => ({ value: item.name, label: `${item.name} · ${item.type}` })),
          ]}
        />
      </Form.Item>
      {messages.length > 1 && (
        <Form.Item noStyle name={`${part}Message`}>
          <Select
            size="small"
            allowClear
            aria-label={`${part === 'key' ? 'Key' : 'Value'} message`}
            placeholder={messages[0]}
            style={{ width: 240 }}
            options={messages.map((name) => ({ value: name, label: name }))}
          />
        </Form.Item>
      )}
    </Space>
  );
}

function choice(subject: string | undefined, message: string | undefined): SchemaChoice | undefined {
  return subject && subject !== TOPIC_FORMAT ? { subject, message: message ?? undefined } : undefined;
}

/** The topic's own format, else its TopicNameStrategy subject, else none. */
function defaultSubject(subjects: Subject[], target: Topic | undefined, part: Part): string {
  const format = part === 'key' ? target?.keyFormat : target?.valueFormat;
  if (format?.encodable) return TOPIC_FORMAT;
  const name = `${target?.name ?? ''}-${part}`;
  return subjects.some((item) => item.name === name) ? name : '';
}

/** A message to start from, for "edit and resend". */
export interface ProduceDraft {
  key?: string | undefined;
  value?: string | null | undefined;
  headers?: { key: string; value: string }[];
  /** Schemas the key and value were decoded with, to encode them again. */
  keySchema?: SchemaChoice | undefined;
  valueSchema?: SchemaChoice | undefined;
  /** The key or value was decoded with the topic's configured format. */
  keySerde?: boolean | undefined;
  valueSerde?: boolean | undefined;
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
  const { info } = useCluster();
  const subjects = useQuery({
    queryKey: ['schemas', cluster],
    queryFn: () => fetchSubjects(cluster),
    enabled: info?.schemaRegistry === true,
    staleTime: 60_000,
  });
  const subjectList = subjects.data ?? [];
  const targetTopic = topics.find((item) => item.name === target);
  const valueSubject = Form.useWatch<string | undefined>('valueSubject', form);
  // Schemas and JSON-like formats take JSON; numbers, UUIDs, hex take text.
  const jsonFormat = /^(protobuf|avro|msgpack|cbor)/.test(targetTopic?.valueFormat?.name ?? '');
  const encoded = Boolean(valueSubject) && (valueSubject !== TOPIC_FORMAT || jsonFormat);
  // A new message starts with the topic's own subjects once they are known.
  const initialTopic = topics.find((item) => item.name === topic);
  useEffect(() => {
    if (draft) return;
    const known = subjects.data ?? [];
    if (!form.isFieldTouched('keySubject'))
      form.setFieldValue('keySubject', defaultSubject(known, initialTopic, 'key'));
    if (!form.isFieldTouched('valueSubject'))
      form.setFieldValue('valueSubject', defaultSubject(known, initialTopic, 'value'));
  }, [draft, form, subjects.data, initialTopic]);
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
          keySubject: draft?.keySerde ? TOPIC_FORMAT : (draft?.keySchema?.subject ?? ''),
          keyMessage: draft?.keySchema?.message,
          valueSubject: draft?.valueSerde ? TOPIC_FORMAT : (draft?.valueSchema?.subject ?? ''),
          valueMessage: draft?.valueSchema?.message,
        }}
        onFinish={(values) => {
          produce.mutate({
            topic: values.topic,
            partition: values.partition ?? null,
            key: values.key?.length ? values.key : null,
            value: values.tombstone ? null : (values.value ?? ''),
            headers: (values.headers ?? []).map((header) => ({ key: header.key, value: header.value ?? '' })),
            keySchema: values.key?.length ? choice(values.keySubject, values.keyMessage) : undefined,
            valueSchema: values.tombstone ? undefined : choice(values.valueSubject, values.valueMessage),
            keySerde: values.keySubject === TOPIC_FORMAT && Boolean(values.key?.length) ? true : undefined,
            valueSerde: values.valueSubject === TOPIC_FORMAT && !values.tombstone ? true : undefined,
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
              onChange={(next: string) => {
                form.setFieldValue('partition', undefined);
                if (!draft) {
                  const nextTopic = topics.find((item) => item.name === next);
                  form.setFieldValue('keySubject', defaultSubject(subjectList, nextTopic, 'key'));
                  form.setFieldValue('valueSubject', defaultSubject(subjectList, nextTopic, 'value'));
                }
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
        <Form.Item
          label={
            <Space>
              Key
              {(subjectList.length > 0 || targetTopic?.keyFormat?.encodable === true) && (
                <SchemaPicker cluster={cluster} part="key" subjects={subjectList} format={targetTopic?.keyFormat} />
              )}
            </Space>
          }
          tooltip="Empty: no key. With a schema, the key is JSON."
        >
          <Form.Item noStyle name="key">
            <Input placeholder="optional" aria-label="Key" />
          </Form.Item>
        </Form.Item>
        <Form.Item
          label={
            <Space>
              Value
              {(subjectList.length > 0 || targetTopic?.valueFormat?.encodable === true) && (
                <SchemaPicker cluster={cluster} part="value" subjects={subjectList} format={targetTopic?.valueFormat} />
              )}
              {!encoded && (
                <Segmented<EditorMode>
                  size="small"
                  options={MODES}
                  value={mode}
                  onChange={(next) => {
                    setMode(next);
                    form.setFields([{ name: 'value', errors: [] }]);
                  }}
                />
              )}
              {(mode === 'json' || encoded) && (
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
                  const error = (mode === 'json' || encoded) && !isTombstone && value?.trim() ? jsonError(value) : null;
                  if (error === null) return Promise.resolve();
                  return Promise.reject(
                    new Error(
                      encoded
                        ? `Invalid JSON: ${error}. The schema encodes JSON.`
                        : `Invalid JSON: ${error}. Switch to Text to send it as is.`
                    )
                  );
                },
              },
            ]}
          >
            <LazyCodeEditor mode={encoded ? 'json' : mode} readOnly={isTombstone} ariaLabel="Value" />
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
