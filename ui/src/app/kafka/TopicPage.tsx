import {
  FilterOutlined,
  MinusSquareOutlined,
  PlusSquareOutlined,
  ReloadOutlined,
  SendOutlined,
} from '@ant-design/icons';
import { useList } from '@refinedev/core';
import { Alert, Button, Form, Input, InputNumber, Select, Space, Table, Tabs, Tooltip, Typography } from 'antd';
import { useMemo, useState } from 'react';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { z } from 'zod';

import { detectPayload, previewOf } from '@/shared/format/detect';
import { FormatViewer } from '@/shared/ui/FormatViewer';

import type { KafkaMessage, Topic } from '../api/schemas';
import { ProduceModal } from './ProduceModal';
import { SearchPanel } from './SearchPanel';
import {
  buildQuery,
  conditionError,
  EMPTY_SEARCH,
  SEARCH_LIMIT_MAX,
  type SearchState,
  searchStateSchema,
  VIEW_LIMIT_DEFAULT,
} from './search-query';

type MessageRow = KafkaMessage & { id: string };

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

function RowDetails({ message, onFilterHeader }: RowDetailsProps) {
  return (
    <Tabs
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

export function TopicPage() {
  const { cluster = '', topic = '' } = useParams();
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

  const topics = useList<Topic>({
    resource: 'topics',
    pagination: { mode: 'off' },
    meta: { cluster },
  });
  const partitions = topics.result.data.find((item) => item.name === topic)?.partitions ?? [];
  const clusters = useList<{ id: string; readOnly: boolean }>({ resource: 'clusters', pagination: { mode: 'off' } });
  const canProduce = clusters.result.data.some((item) => item.id === cluster && !item.readOnly);
  const [isProducing, setIsProducing] = useState(false);

  const messages = useList<MessageRow>({
    resource: 'messages',
    pagination: { mode: 'off' },
    meta: query
      ? { cluster, topic, ...applied.filters, limit: applied.search.limit, q: query, scan: applied.search.scan }
      : { cluster, topic, ...applied.filters },
  });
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
      <Link to={{ pathname: '..', search: `?cluster=${encodeURIComponent(cluster)}` }}>← To topics</Link>
      <Typography.Title level={3}>
        {topic} <Typography.Text type="secondary">({cluster})</Typography.Text>
      </Typography.Title>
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
            options={partitions.map((partition) => ({ value: partition.id, label: partition.id }))}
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
        {canProduce && (
          <Form.Item>
            <Button
              icon={<SendOutlined />}
              onClick={() => {
                setIsProducing(true);
              }}
            >
              Produce
            </Button>
          </Form.Item>
        )}
      </Form>
      {isProducing && (
        <ProduceModal
          cluster={cluster}
          topic={topic}
          onClose={() => {
            setIsProducing(false);
          }}
          onProduced={() => {
            setIsProducing(false);
            void messages.query.refetch();
            void topics.query.refetch();
          }}
        />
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
      {topics.query.isError && (
        <Alert type="error" showIcon message="Failed to load topics" description={topics.query.error.message} />
      )}
      {messages.query.isError && (
        <Alert type="error" showIcon message="Failed to load messages" description={messages.query.error.message} />
      )}
      {query && messages.query.isSuccess && (
        <Typography.Text type="secondary">
          {`Found ${String(messages.result.data.length)} of ${scanned.toLocaleString()} scanned messages${isLimitReached ? '. Limit reached, search stopped' : ''}`}
        </Typography.Text>
      )}
      {query && messages.query.isSuccess && !isComplete && (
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
        loading={messages.query.isLoading}
        dataSource={messages.result.data}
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
        ]}
      />
    </Space>
  );
}
