import {
  DeleteOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  ReloadOutlined,
  SaveOutlined,
} from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Descriptions, Popconfirm, Space, Table, Tag, Typography } from 'antd';
import { useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router-dom';

import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import {
  type ConnectorAction,
  connectorAction,
  fetchConnector,
  restartTask,
  setConnectorConfig,
} from '../api/kafka-api';
import type { Connector } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';
import { formatConfig, parseConfig } from './config';
import { ConnectState } from './state';

type Task = Connector['tasks'][number];

export function ConnectorPage() {
  const { cluster, can } = useCluster();
  const { connect = '', connector = '' } = useParams();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const [draft, setDraft] = useState<string | null>(null);
  const detail = useQuery({
    queryKey: ['connector', cluster, connect, connector],
    queryFn: () => fetchConnector(cluster, connect, connector),
    refetchInterval: 5_000,
  });
  const refresh = () => {
    void queryClient.invalidateQueries({ queryKey: ['connector', cluster, connect, connector] });
    void queryClient.invalidateQueries({ queryKey: ['connect', cluster] });
  };
  const act = useMutation({
    mutationFn: (action: ConnectorAction) => connectorAction(cluster, connect, connector, action),
    onSuccess: (_, action) => {
      void message.success(`${connector}: ${action} sent`);
      if (action === 'delete') {
        void queryClient.invalidateQueries({ queryKey: ['connect', cluster] });
        navigate('../..', { relative: 'path' });
      } else refresh();
    },
  });
  const restart = useMutation({
    mutationFn: (task: number) => restartTask(cluster, connect, connector, task),
    onSuccess: (_, task) => {
      void message.success(`Task ${String(task)} restarted`);
      refresh();
    },
  });
  const save = useMutation({
    mutationFn: (text: string) => setConnectorConfig(cluster, connect, connector, parseConfig(text)),
    onSuccess: () => {
      void message.success('Settings saved');
      setDraft(null);
      refresh();
    },
  });
  const data = detail.data;
  const isAdmin = can('admin');
  const error = act.error ?? restart.error ?? save.error;
  const original = data ? formatConfig(data.config) : '';

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Link to="../..">← To Kafka Connect</Link>
      <Space align="center" wrap>
        <Typography.Title level={3} style={{ margin: 0 }}>
          {connector}
        </Typography.Title>
        {data && <ConnectState state={data.connector.state} />}
        <span style={{ flex: 1 }} />
        {isAdmin && data && (
          <>
            {data.connector.state === 'PAUSED' ? (
              <Button
                icon={<PlayCircleOutlined />}
                onClick={() => {
                  act.mutate('resume');
                }}
              >
                Resume
              </Button>
            ) : (
              <Button
                icon={<PauseCircleOutlined />}
                onClick={() => {
                  act.mutate('pause');
                }}
              >
                Pause
              </Button>
            )}
            <Button
              icon={<ReloadOutlined />}
              onClick={() => {
                act.mutate('restart');
              }}
            >
              Restart
            </Button>
            <Popconfirm
              title={`Delete connector ${connector}?`}
              description="Its settings are removed; committed offsets stay in Kafka."
              okButtonProps={{ danger: true }}
              okText="Delete"
              onConfirm={() => {
                act.mutate('delete');
              }}
            >
              <Button danger icon={<DeleteOutlined />}>
                Delete
              </Button>
            </Popconfirm>
          </>
        )}
      </Space>
      {detail.isError && (
        <Alert type="error" showIcon message="Failed to load the connector" description={detail.error.message} />
      )}
      {error && <Alert type="error" showIcon message="Failed" description={error.message} />}
      {data?.connector.trace && (
        <Alert
          type="error"
          showIcon
          message="Connector failed"
          description={<pre style={{ whiteSpace: 'pre-wrap', margin: 0 }}>{data.connector.trace}</pre>}
        />
      )}
      {data && (
        <Descriptions size="small" column={4} bordered>
          <Descriptions.Item label="Connect">{connect}</Descriptions.Item>
          <Descriptions.Item label="Type">{data.type || '—'}</Descriptions.Item>
          <Descriptions.Item label="Worker">{data.connector.worker_id || '—'}</Descriptions.Item>
          <Descriptions.Item label="Topics">
            {data.topics.length === 0
              ? '—'
              : data.topics.map((topic) => (
                  <Tag key={topic}>
                    <Link to={`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}`}>
                      {topic}
                    </Link>
                  </Tag>
                ))}
          </Descriptions.Item>
        </Descriptions>
      )}
      <Typography.Title level={5}>Tasks</Typography.Title>
      <Table<Task>
        rowKey="id"
        size="small"
        loading={detail.isLoading}
        dataSource={data?.tasks ?? []}
        pagination={false}
        expandable={{
          rowExpandable: (task) => Boolean(task.trace),
          expandedRowRender: (task) => <pre style={{ whiteSpace: 'pre-wrap', margin: 0 }}>{task.trace}</pre>,
        }}
        columns={[
          { title: 'Task', dataIndex: 'id' },
          { title: 'State', dataIndex: 'state', render: (state: string) => <ConnectState state={state} /> },
          { title: 'Worker', dataIndex: 'worker_id' },
          ...(isAdmin
            ? [
                {
                  render: (_: unknown, task: Task) => (
                    <Button
                      size="small"
                      icon={<ReloadOutlined />}
                      loading={restart.isPending && restart.variables === task.id}
                      onClick={() => {
                        restart.mutate(task.id);
                      }}
                    >
                      Restart
                    </Button>
                  ),
                },
              ]
            : []),
        ]}
      />
      <Space align="center">
        <Typography.Title level={5} style={{ margin: 0 }}>
          Settings
        </Typography.Title>
        <Typography.Text type="secondary">Secrets are shown as ******; leave them so to keep them.</Typography.Text>
        {isAdmin && draft !== null && draft !== original && (
          <>
            <Button
              type="primary"
              size="small"
              icon={<SaveOutlined />}
              loading={save.isPending}
              onClick={() => {
                save.mutate(draft);
              }}
            >
              Save
            </Button>
            <Button
              size="small"
              onClick={() => {
                setDraft(null);
              }}
            >
              Discard
            </Button>
          </>
        )}
      </Space>
      {data && (
        <LazyCodeEditor
          mode="json"
          value={draft ?? original}
          readOnly={!isAdmin}
          onChange={setDraft}
          height="360px"
          ariaLabel="Connector settings"
        />
      )}
    </Space>
  );
}
