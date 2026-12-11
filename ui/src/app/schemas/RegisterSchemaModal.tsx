import { useMutation } from '@tanstack/react-query';
import { Alert, App, Form, Input, Modal, Segmented } from 'antd';

import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import { createSchema } from '../api/kafka-api';

const TYPES = [
  { value: 'AVRO', label: 'Avro' },
  { value: 'PROTOBUF', label: 'Protobuf' },
  { value: 'JSON', label: 'JSON Schema' },
];

const EXAMPLES: Record<string, string> = {
  AVRO: '{\n  "type": "record",\n  "name": "Example",\n  "fields": [\n    { "name": "id", "type": "long" }\n  ]\n}',
  PROTOBUF: 'syntax = "proto3";\n\nmessage Example {\n  int64 id = 1;\n}',
  JSON: '{\n  "type": "object",\n  "properties": {\n    "id": { "type": "integer" }\n  }\n}',
};

interface Values {
  subject: string;
  type: string;
  schema: string;
}

interface Props {
  cluster: string;
  /** Registers a new version of this subject; without it asks for a name. */
  subject?: { name: string; type: string; schema: string };
  onClose: () => void;
  onRegistered: (subject: string) => void;
}

/** Registers a schema; the registry refuses one incompatible with earlier versions. */
export function RegisterSchemaModal({ cluster, subject, onClose, onRegistered }: Props) {
  const { message } = App.useApp();
  const [form] = Form.useForm<Values>();
  const type = Form.useWatch('type', form) as string | undefined;
  const register = useMutation({
    mutationFn: (values: Values) =>
      createSchema(cluster, subject?.name ?? values.subject.trim(), { type: values.type, schema: values.schema }),
    onSuccess: (created) => {
      void message.success(`Registered ${created.name} version ${String(created.version)}`);
      onRegistered(created.name);
    },
  });

  return (
    <Modal
      open
      width={760}
      title={subject ? `New version of ${subject.name}` : 'New subject'}
      okText="Register"
      confirmLoading={register.isPending}
      onOk={() => {
        form.submit();
      }}
      onCancel={onClose}
    >
      <Form<Values>
        form={form}
        layout="vertical"
        initialValues={{
          subject: '',
          type: subject?.type ?? 'AVRO',
          schema: subject?.schema ?? EXAMPLES.AVRO,
        }}
        onFinish={(values) => {
          register.mutate(values);
        }}
      >
        {!subject && (
          <Form.Item
            name="subject"
            label="Subject"
            tooltip="By convention <topic>-value or <topic>-key"
            rules={[{ required: true, whitespace: true, message: 'Enter a subject name' }]}
          >
            <Input placeholder="orders-value" />
          </Form.Item>
        )}
        <Form.Item name="type" label="Type">
          <Segmented
            options={TYPES}
            disabled={Boolean(subject)}
            onChange={(next) => {
              const current = form.getFieldValue('schema') as string;
              if (Object.values(EXAMPLES).includes(current)) form.setFieldValue('schema', EXAMPLES[next]);
            }}
          />
        </Form.Item>
        <Form.Item name="schema" label="Schema" rules={[{ required: true, message: 'Enter the schema' }]}>
          <LazyCodeEditor mode={type === 'PROTOBUF' ? 'protobuf' : 'json'} ariaLabel="Schema" height="360px" />
        </Form.Item>
      </Form>
      {register.isError && (
        <Alert type="error" showIcon message="Not registered" description={register.error.message} />
      )}
    </Modal>
  );
}
