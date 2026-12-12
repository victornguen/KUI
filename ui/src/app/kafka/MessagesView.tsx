import {
  FilterOutlined,
  MinusSquareOutlined,
  PlusSquareOutlined,
  ReloadOutlined,
  CopyOutlined,
  DownloadOutlined,
  PauseCircleOutlined,
  PlayCircleOutlined,
  EditOutlined,
} from '@ant-design/icons';
import { useList } from '@refinedev/core';
import {
  Alert,
  Badge,
  Button,
  Form,
  Input,
  InputNumber,
  Select,
  Space,
  Table,
  Tabs,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import { useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { z } from 'zod';

import { detectPayload, previewOf } from '@/shared/format/detect';
import { FormatViewer } from '@/shared/ui/FormatViewer';

import type { FormatRef, KafkaMessage, SchemaRef, TopicFormat } from '../api/schemas';
import { SearchPanel } from './SearchPanel';
import { useLiveTail } from './useLiveTail';
import {
  buildQuery,
  conditionError,
  EMPTY_SEARCH,
  SEARCH_LIMIT_MAX,
  type SearchState,
  searchStateSchema,
  VIEW_LIMIT_DEFAULT,
} from './search-query';

export type MessageRow = KafkaMessage & { id: string };

/** Saves the loaded messages as a JSON file, payloads as shown (masked). */
function exportMessages(topic: string, messages: MessageRow[]) {
  const rows = messages.map(({ partition, offset, timestamp, key, value, headers }) => ({
    partition,
    offset,
    timestamp,
    key,
    value,
    headers,
  }));
  const url = URL.createObjectURL(new Blob([JSON.stringify(rows, null, 2)], { type: 'application/json' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = `${topic}-${new Date().toISOString().replaceAll(':', '-')}.json`;
  link.click();
  URL.revokeObjectURL(url);
}

interface MessagesExtra {
  scanned?: number;
  complete?: boolean;
  limitReached?: boolean;
  [key: string]: unknown;
}

const filterValuesSchema = z.object({
  partition: z.number().int().optional(),
  from: z.enum(['end', 'beginning', 'offset', 'timestamp']).default('end'),
  offset: z.number().int().optional(),
  timestamp: z.string().optional(),
  limit: z.number().int().min(1).max(SEARCH_LIMIT_MAX).default(VIEW_LIMIT_DEFAULT),
});

type FilterValues = z.infer<typeof filterValuesSchema>;

const viewSchema = z.object({
  filters: filterValuesSchema.catch(filterValuesSchema.parse({})),
  search: searchStateSchema.catch(EMPTY_SEARCH),
});

type View = z.infer<typeof viewSchema>;

const DEFAULT_VIEW: View = viewSchema.parse({ search: EMPTY_SEARCH });

function readView(raw: string | null): View {
  if (!raw) return DEFAULT_VIEW;
  try {
    const parsed = viewSchema.safeParse(JSON.parse(raw));
    return parsed.success ? parsed.data : DEFAULT_VIEW;
  } catch {
    return DEFAULT_VIEW;
  }
}

const FROM_OPTIONS = [
  { value: 'end', label: 'From end (newest)' },
  { value: 'beginning', label: 'From beginning' },
  { value: 'offset', label: 'From offset' },
  { value: 'timestamp', label: 'From date & time' },
];

interface RowDetailsProps {
  message: MessageRow;
  onFilterHeader: (key: string, value: string) => void;
}

function SchemaTag({ label, schema }: { label: string; schema: SchemaRef | undefined }) {
  if (!schema) return null;
  const text = `${label}: ${schema.subject ?? `schema ${String(schema.id)}`}`;
  return schema.error ? (
    <Tooltip title={schema.error}>
      <Tag color="error">{`${text}, not decoded`}</Tag>
    </Tooltip>
  ) : (
    <Tooltip title={`Decoded from ${schema.type ?? ''} with schema ID ${String(schema.id)}`}>
      <Tag color="blue">{text}</Tag>
    </Tooltip>
  );
}

function FormatTag({ label, format }: { label: string; format: FormatRef | undefined }) {
  if (!format) return null;
  return format.error ? (
    <Tooltip title={format.error}>
      <Tag color="error">{`${label}: ${format.name}, not decoded`}</Tag>
    </Tooltip>
  ) : (
    <Tooltip title="Decoded with the format set for this topic">
      <Tag color="purple">{`${label}: ${format.name}`}</Tag>
    </Tooltip>
  );
}

function RowDetails({ message, onFilterHeader }: RowDetailsProps) {
  return (
    <Tabs
      tabBarExtraContent={
        <Space size={0}>
          <SchemaTag label="Key" schema={message.keySchema} />
          <SchemaTag label="Value" schema={message.valueSchema} />
          <FormatTag label="Key" format={message.keyFormat} />
          <FormatTag label="Value" format={message.valueFormat} />
        </Space>
      }
      items={[
        { key: 'value', label: 'Value', children: <FormatViewer value={detectPayload(message.value)} /> },
        {
          key: 'headers',
          label: `Headers (${String(message.headers.length)})`,
          children: (
            <Table
              size="small"
              pagination={false}
              rowKey={(header, index) => `${header.key}:${String(index)}`}
              dataSource={message.headers}
              columns={[
                { title: 'Key', dataIndex: 'key', width: 200 },
                {
                  title: 'Value',
                  dataIndex: 'value',
                  render: (value: KafkaMessage['headers'][number]['value']) => (
                    <FormatViewer value={detectPayload(value)} />
                  ),
                },
                {
                  width: 48,
                  render: (_: unknown, header: KafkaMessage['headers'][number]) => {
                    const text = header.value.text;
                    return text === undefined ? null : (
                      <Tooltip title="Add a condition on this header">
                        <Button
                          size="small"
                          aria-label={`Filter by header ${header.key}`}
                          icon={<FilterOutlined />}
                          onClick={() => {
                            onFilterHeader(header.key, text);
                          }}
                        />
                      </Tooltip>
                    );
                  },
                },
              ]}
            />
          ),
        },
        { key: 'key', label: 'Key', children: <FormatViewer value={detectPayload(message.key)} /> },
      ]}
    />
  );
}

function toLocalInput(iso: string): string {
  const date = new Date(iso);
  return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
}

interface MessagesViewProps {
  cluster: string;
  topic: string;
  partitionIds: number[];
  canProduce: boolean;
  onResend: (message: MessageRow) => void;
  onCopy: (message: MessageRow) => void;
  /** The topic's configured formats, to tell what can be sent again. */
  formatsOfTopic?: { key?: TopicFormat | undefined; value?: TopicFormat | undefined } | undefined;
}

export function MessagesView({
  cluster,
  topic,
  partitionIds,
  canProduce,
  onResend,
  onCopy,
  formatsOfTopic,
}: MessagesViewProps) {
  const [form] = Form.useForm<FilterValues>();
  const [searchParams, setSearchParams] = useSearchParams();
  const applied = useMemo(() => readView(searchParams.get('view')), [searchParams]);
  const [search, setSearch] = useState<SearchState>(applied.search);
  const query = buildQuery(applied.search);

  const [isApplyBlocked, setIsApplyBlocked] = useState(false);

  const apply = (view: View) => {
    const isInvalid = view.search.conditions.some((condition) => conditionError(condition) !== null);
    setIsApplyBlocked(isInvalid);
    if (isInvalid) return;
    setSearchParams(
      (params) => {
        params.set('view', JSON.stringify(view));
        return params;
      },
      { replace: true }
    );
  };

  const [isLive, setIsLive] = useState(false);
  const liveParams = new URLSearchParams();
  if (query) liveParams.set('q', query);
  if (applied.filters.partition !== undefined) liveParams.set('partition', String(applied.filters.partition));
  const live = useLiveTail(
    isLive
      ? `/api/v1/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/tail?${liveParams.toString()}`
      : null
  );
  const messages = useList<MessageRow>({
    resource: 'messages',
    pagination: { mode: 'off' },
    meta: query
      ? { cluster, topic, ...applied.filters, limit: applied.search.limit, q: query, scan: applied.search.scan }
      : { cluster, topic, ...applied.filters },
    queryOptions: { enabled: !isLive },
  });
  const rows = isLive ? live.rows : messages.result.data;
  const [expanded, setExpanded] = useState<readonly React.Key[]>([]);
  const extra: MessagesExtra | undefined = messages.query.data;
  const scanned = extra?.scanned ?? 0;
  const isComplete = extra?.complete !== false;
  const isLimitReached = extra?.limitReached === true;
  const headerNames = useMemo(
    () => [...new Set(messages.result.data.flatMap((message) => message.headers.map((header) => header.key)))].sort(),
    [messages.result.data]
  );

  return (
    <Space direction="vertical" size="middle" style={{ width: '100%' }}>
      <Form
        form={form}
        layout="inline"
        initialValues={{
          ...applied.filters,
          timestamp: applied.filters.timestamp ? toLocalInput(applied.filters.timestamp) : undefined,
        }}
        onFinish={(values) => {
          apply({
            filters: { ...values, timestamp: values.timestamp ? new Date(values.timestamp).toISOString() : undefined },
            search,
          });
        }}
      >
        <Form.Item
          name="partition"
          label="Partition"
          dependencies={['from']}
          rules={[
            ({ getFieldValue }) => ({
              validator: (_, value: number | undefined) =>
                getFieldValue('from') === 'offset' && value === undefined
                  ? Promise.reject(new Error('Partition is required'))
                  : Promise.resolve(),
            }),
          ]}
        >
          <Select
            allowClear
            placeholder="All"
            style={{ width: 100 }}
            options={partitionIds.map((id) => ({ value: id, label: id }))}
          />
        </Form.Item>
        <Form.Item name="from" label="Start">
          <Select style={{ width: 180 }} options={FROM_OPTIONS} />
        </Form.Item>
        <Form.Item noStyle shouldUpdate={(prev: FilterValues, next: FilterValues) => prev.from !== next.from}>
          {({ getFieldValue }) =>
            getFieldValue('from') === 'offset' ? (
              <Form.Item name="offset" label="Offset" rules={[{ required: true, message: 'Enter an offset' }]}>
                <InputNumber min={0} />
              </Form.Item>
            ) : getFieldValue('from') === 'timestamp' ? (
              <Form.Item name="timestamp" label="Time" rules={[{ required: true, message: 'Enter a time' }]}>
                <Input type="datetime-local" />
              </Form.Item>
            ) : null
          }
        </Form.Item>
        <Form.Item
          name="limit"
          label="Limit"
          tooltip="How many messages to show without a search. With a search, «Find at most» applies"
        >
          <InputNumber min={1} max={SEARCH_LIMIT_MAX} />
        </Form.Item>
        <Form.Item>
          <Button type="primary" htmlType="submit">
            Apply
          </Button>
        </Form.Item>
        <Form.Item>
          <Button
            icon={<ReloadOutlined />}
            loading={messages.query.isFetching}
            onClick={() => {
              void messages.query.refetch();
            }}
          >
            Refresh
          </Button>
        </Form.Item>
        <Form.Item>
          <Tooltip title="Show new messages as they arrive, with the search and partition above">
            <Button
              type={isLive ? 'primary' : 'default'}
              danger={isLive}
              icon={isLive ? <PauseCircleOutlined /> : <PlayCircleOutlined />}
              onClick={() => {
                setIsLive(!isLive);
              }}
            >
              {isLive ? 'Stop live' : 'Live'}
            </Button>
          </Tooltip>
        </Form.Item>
        <Form.Item>
          <Button
            icon={<DownloadOutlined />}
            disabled={rows.length === 0}
            onClick={() => {
              exportMessages(topic, rows);
            }}
          >
            Export
          </Button>
        </Form.Item>
      </Form>
      {isLive && (
        <Space>
          <Badge status={live.status === 'live' ? 'processing' : live.status === 'error' ? 'error' : 'default'} />
          <Typography.Text type={live.status === 'error' ? 'danger' : 'secondary'}>
            {live.status === 'error'
              ? live.error
              : live.status === 'connecting'
                ? 'Connecting…'
                : `Live: ${String(live.rows.length)} new messages${live.skipped > 0 ? `, ${live.skipped.toLocaleString()} more skipped (too fast to show)` : ''}`}
          </Typography.Text>
        </Space>
      )}
      <SearchPanel
        value={search}
        headerNames={headerNames}
        onChange={(next) => {
          setSearch(next);
          setIsApplyBlocked(false);
        }}
        onSubmit={() => {
          form.submit();
        }}
      />
      {isApplyBlocked && <Typography.Text type="danger">Fix the search conditions</Typography.Text>}
      {messages.query.isError && (
        <Alert type="error" showIcon message="Failed to load messages" description={messages.query.error.message} />
      )}
      {!isLive && query && messages.query.isSuccess && (
        <Typography.Text type="secondary">
          {`Found ${String(messages.result.data.length)} of ${scanned.toLocaleString()} scanned messages${isLimitReached ? '. Limit reached, search stopped' : ''}`}
        </Typography.Text>
      )}
      {!isLive && query && messages.query.isSuccess && !isComplete && (
        <Alert
          type="warning"
          showIcon
          message="Search timed out: not every message was scanned"
          description="The result may be incomplete. Reduce «Depth» or pick a partition and start point closer to the messages you need."
        />
      )}
      <Table<MessageRow>
        rowKey="id"
        size="small"
        loading={!isLive && messages.query.isLoading}
        dataSource={rows}
        locale={isLive ? { emptyText: 'Waiting for new messages…' } : {}}
        pagination={{ pageSize: 50, hideOnSinglePage: true, showSizeChanger: false }}
        expandable={{
          showExpandColumn: false,
          expandedRowKeys: expanded,
          onExpandedRowsChange: setExpanded,
          expandedRowRender: (message) => (
            <RowDetails
              message={message}
              onFilterHeader={(key, value) => {
                const next = {
                  ...search,
                  conditions: [
                    ...search.conditions,
                    { field: 'header' as const, name: key, operator: 'equals' as const, value },
                  ],
                };
                setSearch(next);
                apply({ filters: applied.filters, search: next });
              }}
            />
          ),
        }}
        columns={[
          {
            title: 'Time',
            dataIndex: 'timestamp',
            render: (value: string, message) => {
              const isOpen = expanded.includes(message.id);
              return (
                <Button
                  type="text"
                  aria-expanded={isOpen}
                  aria-label={`${isOpen ? 'Collapse' : 'Expand'} row ${new Date(value).toLocaleString()}`}
                  icon={isOpen ? <MinusSquareOutlined /> : <PlusSquareOutlined />}
                  onClick={() => {
                    setExpanded(isOpen ? expanded.filter((key) => key !== message.id) : [...expanded, message.id]);
                  }}
                >
                  {new Date(value).toLocaleString()}
                </Button>
              );
            },
          },
          { title: 'Partition', dataIndex: 'partition', align: 'right' },
          { title: 'Offset', dataIndex: 'offset', align: 'right' },
          {
            title: 'Key',
            render: (_: unknown, message) => previewOf(message.key, 40),
            ellipsis: true,
          },
          {
            title: 'Value',
            render: (_: unknown, message) => previewOf(message.value),
            ellipsis: true,
          },
          { title: 'Headers', align: 'right', render: (_: unknown, message) => message.headers.length },
          ...(canProduce
            ? [
                {
                  width: 96,
                  render: (_: unknown, message: MessageRow) => {
                    const isBinary =
                      (message.key?.base64 !== undefined && message.key.text === undefined) ||
                      (message.value?.base64 !== undefined && message.value.text === undefined);
                    const undecoded = [message.keySchema, message.valueSchema].some(
                      (schema) => schema !== undefined && (schema.error !== undefined || !schema.subject)
                    );
                    const formats = [
                      [message.keyFormat, formatsOfTopic?.key],
                      [message.valueFormat, formatsOfTopic?.value],
                    ] as const;
                    const formatBlocked = formats.find(
                      ([decoded, configured]) => decoded && (decoded.error !== undefined || !configured?.encodable)
                    );
                    const resendBlocked = message.masked
                      ? 'Masked data would be sent as shown: use Copy'
                      : undecoded
                        ? 'Not decoded with its schema: use Copy'
                        : formatBlocked
                          ? `${formatBlocked[0]?.name ?? 'This format'} cannot be sent again: use Copy`
                          : isBinary
                            ? 'Binary data cannot be edited: use Copy'
                            : null;
                    return (
                      <Space size={4}>
                        <Tooltip title={resendBlocked ?? 'Edit and send again'}>
                          <Button
                            size="small"
                            aria-label="Edit and resend"
                            icon={<EditOutlined />}
                            disabled={resendBlocked !== null}
                            onClick={() => {
                              onResend(message);
                            }}
                          />
                        </Tooltip>
                        <Tooltip title="Copy to a topic, byte for byte">
                          <Button
                            size="small"
                            aria-label="Copy to topic"
                            icon={<CopyOutlined />}
                            onClick={() => {
                              onCopy(message);
                            }}
                          />
                        </Tooltip>
                      </Space>
                    );
                  },
                },
              ]
            : []),
        ]}
      />
    </Space>
  );
}
