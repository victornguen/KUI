import {
  ClearOutlined,
  DeleteOutlined,
  EditOutlined,
  PlusOutlined,
  SendOutlined,
  SwapOutlined,
  WarningOutlined,
} from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Alert,
  App,
  Button,
  Form,
  Input,
  InputNumber,
  Modal,
  Popconfirm,
  Space,
  Table,
  Tabs,
  Tag,
  Typography,
} from 'antd';
import { useState } from 'react';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';

import { formatBytes } from '@/shared/format/bytes';

import {
  alterTopicConfig,
  cancelMoves,
  deleteTopic,
  fetchTopic,
  fetchTopics,
  purgeTopic,
  setPartitions,
} from '../api/kafka-api';
import type { ConfigEntry, Topic } from '../api/schemas';
import { ConfigTable } from '../cluster/ConfigTable';
import { MetricChart } from '../cluster/MetricChart';
import { useCluster } from '../cluster/useCluster';
import { GroupState, Lag } from '../groups/state';
import { CopyMessageModal } from './CopyMessageModal';
import { MessagesView, type MessageRow } from './MessagesView';
import { MoveReplicasModal } from './MoveReplicasModal';
import { type ProduceDraft, ProduceModal } from './ProduceModal';
import { messageCount } from './TopicsPage';

type Partition = Topic['partitions'][number];

function draftOf(message: MessageRow): ProduceDraft {
  const masked = message.headers.filter((header) => header.masked === true || header.value.text === undefined);
  return {
    key: message.key?.text,
    value: message.value === null || message.value === undefined ? null : message.value.text,
    headers: message.headers
      .filter((header) => !masked.includes(header))
      .map((header) => ({ key: header.key, value: header.value.text ?? '' })),
    keySchema: message.keySchema?.subject
      ? { subject: message.keySchema.subject, message: message.keySchema.message }
      : undefined,
    valueSchema: message.valueSchema?.subject
      ? { subject: message.valueSchema.subject, message: message.valueSchema.message }
      : undefined,
    keySerde: message.keyFormat !== undefined,
    valueSerde: message.valueFormat !== undefined,
    note:
      masked.length > 0
        ? `${String(masked.length)} masked or binary headers were left out. Use Copy to send the message exactly as it is.`
        : undefined,
  };
}

function EditSettingModal({
  entry,
  onClose,
  onSave,
}: {
  entry: ConfigEntry;
  onClose: () => void;
  onSave: (value: string) => Promise<unknown>;
}) {
  const [form] = Form.useForm<{ value: string }>();
  const [error, setError] = useState<string | null>(null);
  return (
    <Modal
      title={entry.name}
      open
      okText="Save"
      onCancel={onClose}
      onOk={() => {
        void form
          .validateFields()
          .then(({ value }) => onSave(value))
          .then(onClose, (cause: unknown) => {
            setError(cause instanceof Error ? cause.message : 'Check the value');
          });
      }}
    >
      <Form form={form} layout="vertical" initialValues={{ value: entry.value }}>
        <Form.Item name="value" label="Value" rules={[{ required: true }]}>
          <Input />
        </Form.Item>
      </Form>
      {error && <Alert type="error" showIcon message={error} />}
    </Modal>
  );
}

export function TopicPage() {
  const { cluster, can } = useCluster();
  const { topic = '' } = useParams();
  const [params, setParams] = useSearchParams();
  const tab = params.get('tab') ?? 'messages';
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { message } = App.useApp();
  const detail = useQuery({
    queryKey: ['topic', cluster, topic],
    queryFn: () => fetchTopic(cluster, topic),
    // Follow a replica move until it is done.
    refetchInterval: (query) => (query.state.data?.topic.partitions.some((p) => p.moving) ? 5000 : false),
  });
  const topics = useQuery({ queryKey: ['topics', cluster], queryFn: () => fetchTopics(cluster) });
  const [draft, setDraft] = useState<ProduceDraft | null>(null);
  const [copying, setCopying] = useState<MessageRow | null>(null);
  const [editing, setEditing] = useState<ConfigEntry | null>(null);
  const [isGrowing, setIsGrowing] = useState(false);
  const [newCount, setNewCount] = useState<number | null>(null);
  const [isMoving, setIsMoving] = useState(false);

  const data = detail.data;
  const partitions = data?.topic.partitions ?? [];
  const isInternal = data?.topic.internal === true || topic.startsWith('__');
  const canProduce = can('producer') && !isInternal;
  const canAdmin = can('admin') && !isInternal;

  const refresh = (changed: string = topic) => {
    void queryClient.invalidateQueries({ queryKey: ['topic', cluster, changed] });
    void queryClient.invalidateQueries({ queryKey: ['topics', cluster] });
    void queryClient.invalidateQueries({ predicate: (query) => query.queryKey.includes('messages') });
  };
  const fail = (error: Error) => {
    void message.error(error.message);
  };
  const purge = useMutation({
    mutationFn: () => purgeTopic(cluster, topic),
    onSuccess: () => {
      void message.success(`All messages of ${topic} deleted`);
      refresh();
    },
    onError: fail,
  });
  const remove = useMutation({
    mutationFn: () => deleteTopic(cluster, topic),
    onSuccess: () => {
      void message.success(`Topic ${topic} deleted`);
      void queryClient.invalidateQueries({ queryKey: ['topics', cluster] });
      navigate(`/clusters/${encodeURIComponent(cluster)}/topics`);
    },
    onError: fail,
  });
  const moving = partitions.filter((partition) => partition.moving);
  const cancelMove = useMutation({
    mutationFn: () => cancelMoves(cluster, topic),
    onSuccess: () => {
      void message.success('Moves cancelled');
      refresh();
    },
    onError: fail,
  });
  const grow = useMutation({
    mutationFn: (count: number) => setPartitions(cluster, topic, count),
    onSuccess: () => {
      setIsGrowing(false);
      refresh();
    },
  });

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Link to={`/clusters/${encodeURIComponent(cluster)}/topics`}>← To topics</Link>
      <Space align="center" wrap style={{ width: '100%' }}>
        <Typography.Title level={3} style={{ margin: 0 }}>
          {topic}
        </Typography.Title>
        {isInternal && <Tag>internal</Tag>}
        {data && (
          <Typography.Text type="secondary">
            {partitions.length} partitions · {data.topic.replicationFactor} replicas · ≈
            {messageCount(data.topic).toLocaleString()} messages · {formatBytes(data.topic.size)}
          </Typography.Text>
        )}
      </Space>
      <Space wrap>
        {canProduce && (
          <Button
            type="primary"
            icon={<SendOutlined />}
            onClick={() => {
              setDraft({});
            }}
          >
            Produce
          </Button>
        )}
        {canAdmin && (
          <>
            <Button
              icon={<PlusOutlined />}
              onClick={() => {
                setNewCount(partitions.length + 1);
                setIsGrowing(true);
              }}
            >
              Add partitions
            </Button>
            <Button
              icon={<SwapOutlined />}
              onClick={() => {
                setIsMoving(true);
              }}
            >
              Move replicas
            </Button>
            <Popconfirm
              title={`Delete every message of ${topic}?`}
              description="The topic and its settings stay. This cannot be undone."
              okText="Delete messages"
              okButtonProps={{ danger: true }}
              onConfirm={() => {
                purge.mutate();
              }}
            >
              <Button icon={<ClearOutlined />} loading={purge.isPending}>
                Purge messages
              </Button>
            </Popconfirm>
            <Popconfirm
              title={`Delete topic ${topic}?`}
              description="The topic and all its messages are deleted. This cannot be undone."
              okText="Delete topic"
              okButtonProps={{ danger: true }}
              onConfirm={() => {
                remove.mutate();
              }}
            >
              <Button danger icon={<DeleteOutlined />} loading={remove.isPending}>
                Delete topic
              </Button>
            </Popconfirm>
          </>
        )}
      </Space>
      {detail.isError && (
        <Alert type="error" showIcon message="Failed to load the topic" description={detail.error.message} />
      )}
      <Tabs
        activeKey={tab}
        onChange={(next) => {
          setParams(
            (current) => {
              current.set('tab', next);
              return current;
            },
            { replace: true }
          );
        }}
        items={[
          {
            key: 'messages',
            label: 'Messages',
            children: (
              <MessagesView
                cluster={cluster}
                topic={topic}
                partitionIds={partitions.map((partition) => partition.id)}
                canProduce={canProduce}
                formatsOfTopic={{ key: detail.data?.topic.keyFormat, value: detail.data?.topic.valueFormat }}
                onResend={(row) => {
                  setDraft(draftOf(row));
                }}
                onCopy={setCopying}
              />
            ),
          },
          {
            key: 'activity',
            label: 'Activity',
            children: <MetricChart cluster={cluster} kind="topic" name={topic} />,
          },
          {
            key: 'partitions',
            label: `Partitions (${String(partitions.length)})`,
            children: (
              <Space direction="vertical" style={{ width: '100%' }}>
                {moving.length > 0 && (
                  <Alert
                    type="info"
                    showIcon
                    message={`Replicas of ${String(moving.length)} partition${moving.length === 1 ? ' are' : 's are'} moving`}
                    action={
                      canAdmin && (
                        <Popconfirm
                          title="Cancel the moves?"
                          description="Partitions keep the replicas they had before."
                          okText="Cancel moves"
                          cancelText="Keep moving"
                          onConfirm={() => {
                            cancelMove.mutate();
                          }}
                        >
                          <Button size="small" loading={cancelMove.isPending}>
                            Cancel moves
                          </Button>
                        </Popconfirm>
                      )
                    }
                  />
                )}
                <Table<Partition>
                  rowKey="id"
                  size="small"
                  dataSource={partitions}
                  pagination={{ pageSize: 100, hideOnSinglePage: true, showSizeChanger: false }}
                  columns={[
                    { title: 'Partition', dataIndex: 'id', align: 'right' },
                    {
                      title: 'Leader',
                      dataIndex: 'leader',
                      render: (leader: number) => (leader < 0 ? <Tag color="red">offline</Tag> : leader),
                    },
                    {
                      title: 'Replicas',
                      dataIndex: 'replicas',
                      render: (ids: number[], partition) => (
                        <>
                          {ids.join(', ')}
                          {partition.moving && (
                            <Tag color="processing" style={{ marginLeft: 8 }}>
                              moving
                              {partition.moving.adding.length > 0 && ` +${partition.moving.adding.join(', +')}`}
                              {partition.moving.removing.length > 0 && ` −${partition.moving.removing.join(', −')}`}
                            </Tag>
                          )}
                        </>
                      ),
                    },
                    {
                      title: 'In sync',
                      dataIndex: 'isr',
                      render: (isr: number[], partition) =>
                        isr.length < partition.replicas.length ? (
                          <Tag color="warning" icon={<WarningOutlined />}>
                            {isr.join(', ') || 'none'}
                          </Tag>
                        ) : (
                          isr.join(', ')
                        ),
                    },
                    {
                      title: 'First offset',
                      dataIndex: 'low',
                      align: 'right',
                      render: (low: number) => low.toLocaleString(),
                    },
                    {
                      title: 'Next offset',
                      dataIndex: 'high',
                      align: 'right',
                      render: (high: number) => high.toLocaleString(),
                    },
                    {
                      title: 'Messages ≈',
                      align: 'right',
                      render: (_: unknown, partition) => (partition.high - partition.low).toLocaleString(),
                    },
                    { title: 'Size', dataIndex: 'size', align: 'right', render: (size: number) => formatBytes(size) },
                  ]}
                />
              </Space>
            ),
          },
          {
            key: 'consumers',
            label: `Consumers (${String(data?.consumers.length ?? 0)})`,
            children: (
              <Table
                rowKey="group"
                size="small"
                dataSource={data?.consumers ?? []}
                pagination={false}
                locale={{ emptyText: 'No consumer group has offsets on this topic' }}
                columns={[
                  {
                    title: 'Group',
                    dataIndex: 'group',
                    render: (group: string) => (
                      <Link to={`/clusters/${encodeURIComponent(cluster)}/groups/${encodeURIComponent(group)}`}>
                        {group}
                      </Link>
                    ),
                  },
                  { title: 'State', dataIndex: 'state', render: (state: string) => <GroupState state={state} /> },
                  { title: 'Lag', dataIndex: 'lag', align: 'right', render: (lag: number) => <Lag lag={lag} /> },
                ]}
              />
            ),
          },
          {
            key: 'settings',
            label: 'Settings',
            children: (
              <ConfigTable
                items={data?.configs ?? []}
                loading={detail.isLoading}
                {...(canAdmin
                  ? {
                      action: (entry: ConfigEntry) => (
                        <Space size={4}>
                          <Button
                            size="small"
                            aria-label={`Edit ${entry.name}`}
                            icon={<EditOutlined />}
                            disabled={entry.sensitive}
                            onClick={() => {
                              setEditing(entry);
                            }}
                          />
                          {!entry.isDefault && (
                            <Popconfirm
                              title={`Reset ${entry.name} to the default?`}
                              onConfirm={() => {
                                void alterTopicConfig(cluster, topic, {}, [entry.name]).then(() => {
                                  refresh();
                                }, fail);
                              }}
                            >
                              <Button size="small">Reset</Button>
                            </Popconfirm>
                          )}
                        </Space>
                      ),
                    }
                  : {})}
              />
            ),
          },
        ]}
      />
      {draft && (
        <ProduceModal
          cluster={cluster}
          topic={topic}
          topics={topics.data ?? []}
          draft={Object.keys(draft).length > 0 ? draft : undefined}
          onClose={() => {
            setDraft(null);
          }}
          onProduced={(target) => {
            setDraft(null);
            refresh(target);
          }}
        />
      )}
      {copying && (
        <CopyMessageModal
          cluster={cluster}
          topic={topic}
          partition={copying.partition}
          offset={copying.offset}
          topics={topics.data ?? []}
          onClose={() => {
            setCopying(null);
          }}
          onCopied={(target) => {
            setCopying(null);
            refresh(target);
          }}
        />
      )}
      {editing && (
        <EditSettingModal
          entry={editing}
          onClose={() => {
            setEditing(null);
          }}
          onSave={(value) =>
            alterTopicConfig(cluster, topic, { [editing.name]: value }, []).then(() => {
              refresh();
            })
          }
        />
      )}
      {isMoving && (
        <MoveReplicasModal
          cluster={cluster}
          topic={topic}
          partitions={partitions}
          onClose={() => {
            setIsMoving(false);
          }}
          onMoved={() => {
            setIsMoving(false);
            void message.success('Replicas are moving');
            refresh();
          }}
        />
      )}
      {isGrowing && (
        <Modal
          title="Add partitions"
          open
          okText="Save"
          confirmLoading={grow.isPending}
          onCancel={() => {
            setIsGrowing(false);
          }}
          onOk={() => {
            if (newCount) grow.mutate(newCount);
          }}
        >
          <Typography.Paragraph type="secondary">
            Kafka can only add partitions. Keys will map to different partitions than before, which breaks per-key
            ordering for consumers that rely on it.
          </Typography.Paragraph>
          <Space>
            New partition count
            <InputNumber min={partitions.length + 1} value={newCount} onChange={setNewCount} />
          </Space>
          {grow.isError && <Alert style={{ marginTop: 16 }} type="error" showIcon message={grow.error.message} />}
        </Modal>
      )}
    </Space>
  );
}
