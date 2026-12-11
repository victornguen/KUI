import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Descriptions, Popconfirm, Select, Space, Tag, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';

import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import { deleteSubject, fetchSubject, setCompatibility } from '../api/kafka-api';
import { useCluster } from '../cluster/useCluster';
import { RegisterSchemaModal } from './RegisterSchemaModal';
import { SchemaType } from './SchemaType';

const LEVELS = ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE'];

function pretty(schema: string, type: string) {
  if (type === 'PROTOBUF') return schema;
  try {
    return JSON.stringify(JSON.parse(schema), null, 2);
  } catch {
    return schema;
  }
}

export function SubjectPage() {
  const { cluster, can } = useCluster();
  const { subject = '' } = useParams();
  const [params, setParams] = useSearchParams();
  const version = Number(params.get('version')) || undefined;
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [isRegistering, setIsRegistering] = useState(false);
  const detail = useQuery({
    queryKey: ['schema', cluster, subject, version],
    queryFn: () => fetchSubject(cluster, subject, version),
  });
  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ['schema', cluster, subject] });
    void queryClient.invalidateQueries({ queryKey: ['schemas', cluster] });
  };
  const compatibility = useMutation({
    mutationFn: (level: string) => setCompatibility(cluster, subject, level),
    onSuccess: (_, level) => {
      void message.success(`Compatibility set to ${level}`);
      refresh();
    },
  });
  const remove = useMutation({
    mutationFn: (only?: number) => deleteSubject(cluster, subject, only),
    onSuccess: (_, only) => {
      refresh();
      if (only && (data?.versions.length ?? 0) > 1) {
        void message.success(`Version ${String(only)} deleted`);
        setParams({});
      } else {
        void message.success(`Subject ${subject} deleted`);
        navigate('..', { relative: 'path' });
      }
    },
  });
  const data = detail.data;
  const error = compatibility.error ?? remove.error;

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Link to="..">← To schemas</Link>
      <Space align="center" wrap>
        <Typography.Title level={3} style={{ margin: 0 }}>
          {subject}
        </Typography.Title>
        {data && <SchemaType type={data.type} />}
        <span style={{ flex: 1 }} />
        {can('admin') && data && (
          <>
            <Button
              icon={<PlusOutlined />}
              onClick={() => {
                setIsRegistering(true);
              }}
            >
              New version
            </Button>
            <Popconfirm
              title={`Delete version ${String(data.version)}?`}
              description="A soft delete: the registry keeps it for messages already written."
              okButtonProps={{ danger: true }}
              okText="Delete"
              onConfirm={() => {
                remove.mutate(data.version);
              }}
            >
              <Button danger loading={remove.isPending && remove.variables !== undefined}>
                Delete version
              </Button>
            </Popconfirm>
            <Popconfirm
              title={`Delete subject ${subject}?`}
              description="A soft delete of every version: decoding existing messages keeps working."
              okButtonProps={{ danger: true }}
              okText="Delete"
              onConfirm={() => {
                remove.mutate(undefined);
              }}
            >
              <Button danger icon={<DeleteOutlined />} loading={remove.isPending && remove.variables === undefined}>
                Delete subject
              </Button>
            </Popconfirm>
          </>
        )}
      </Space>
      {detail.isError && (
        <Alert type="error" showIcon message="Failed to load the subject" description={detail.error.message} />
      )}
      {error && <Alert type="error" showIcon message="Failed" description={error.message} />}
      {data && (
        <Descriptions size="small" column={4} bordered>
          <Descriptions.Item label="Version">
            <Select
              aria-label="Version"
              size="small"
              style={{ width: 120 }}
              value={data.version}
              options={[...data.versions].reverse().map((item) => ({
                value: item,
                label: item === Math.max(...data.versions) ? `${String(item)} (latest)` : String(item),
              }))}
              onChange={(next) => {
                setParams(next === Math.max(...data.versions) ? {} : { version: String(next) });
              }}
            />
          </Descriptions.Item>
          <Descriptions.Item label="Schema ID">{data.id}</Descriptions.Item>
          <Descriptions.Item label="Compatibility">
            {can('admin') ? (
              <Select<string>
                aria-label="Compatibility"
                size="small"
                style={{ width: 210 }}
                value={data.compatibility ?? null}
                loading={compatibility.isPending}
                options={LEVELS.map((level) => ({ value: level, label: level }))}
                onChange={(level) => {
                  compatibility.mutate(level);
                }}
              />
            ) : (
              (data.compatibility ?? '—')
            )}
          </Descriptions.Item>
          <Descriptions.Item label="References">
            {data.references.length === 0
              ? '—'
              : data.references.map((reference) => (
                  <Tag key={reference.name}>
                    <Link to={`../${encodeURIComponent(reference.subject)}?version=${String(reference.version)}`}>
                      {reference.name}
                    </Link>
                  </Tag>
                ))}
          </Descriptions.Item>
        </Descriptions>
      )}
      {data && (
        <LazyCodeEditor
          mode={data.type === 'PROTOBUF' ? 'protobuf' : 'json'}
          value={pretty(data.schema, data.type)}
          readOnly
          height="560px"
          ariaLabel="Schema"
        />
      )}
      {isRegistering && data && (
        <RegisterSchemaModal
          cluster={cluster}
          subject={{ name: subject, type: data.type, schema: pretty(data.schema, data.type) }}
          onClose={() => {
            setIsRegistering(false);
          }}
          onRegistered={() => {
            setIsRegistering(false);
            setParams({});
            refresh();
          }}
        />
      )}
    </Space>
  );
}
