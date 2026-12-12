import { PlayCircleOutlined } from '@ant-design/icons';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Alert, App, Button, Card, Popconfirm, Space, Switch, Table, Tabs, Tag, Tooltip, Typography } from 'antd';
import { useState } from 'react';
import { Link } from 'react-router-dom';

import { LazyCodeEditor } from '@/shared/ui/LazyCodeEditor';

import { fetchKsql, runKsqlQuery, runKsqlStatements } from '../api/kafka-api';
import type { KsqlQuery, KsqlResult, KsqlSource, KsqlStatementAnswer } from '../api/schemas';
import { useCluster } from '../cluster/useCluster';

const STOPPED: Record<NonNullable<KsqlResult['stopped']>, string> = {
  rows: 'Stopped at the row limit',
  size: 'Stopped at 8 MiB',
  time: 'Stopped after 10 seconds',
};

/** SELECT goes to the query endpoint; everything else runs as statements. */
export const isQuery = (sql: string) => /^\s*SELECT\b/i.test(sql.replace(/^\s*--.*$/gm, ''));

function cell(value: unknown): string {
  if (value === null || value === undefined) return '';
  return typeof value === 'string' ? value : JSON.stringify(value);
}

function ResultTable({ result }: { result: KsqlResult }) {
  return (
    <Space direction="vertical" style={{ width: '100%' }}>
      <Space wrap>
        <Typography.Text type="secondary">{result.rows.length} rows</Typography.Text>
        {result.stopped && <Tag>{STOPPED[result.stopped]}</Tag>}
        {result.masked && <Tag color="orange">Masked</Tag>}
      </Space>
      <Table<unknown[]>
        size="small"
        rowKey={(_, index) => String(index)}
        dataSource={result.rows}
        pagination={{ pageSize: 50, hideOnSinglePage: true }}
        scroll={{ x: true }}
        columns={result.columns.map((name, index) => ({
          key: name,
          title: (
            <Tooltip title={result.types[index]}>
              <span>{name}</span>
            </Tooltip>
          ),
          render: (_: unknown, row: unknown[]) => <span style={{ fontFamily: 'monospace' }}>{cell(row[index])}</span>,
        }))}
      />
    </Space>
  );
}

function StatementAnswers({ answers }: { answers: KsqlStatementAnswer[] }) {
  if (answers.length === 0) return <Alert type="success" showIcon message="Done" />;
  return (
    <Space direction="vertical" style={{ width: '100%' }}>
      {answers.map((answer, index) => (
        <Alert
          key={index}
          type="success"
          showIcon
          message={answer.commandStatus?.message ?? answer['@type']}
          description={
            answer.commandStatus ? (
              answer.statementText
            ) : (
              <pre style={{ margin: 0, maxHeight: 320, overflow: 'auto' }}>{JSON.stringify(answer, null, 2)}</pre>
            )
          }
        />
      ))}
    </Space>
  );
}

export function KsqlPage() {
  const { cluster, can, info } = useCluster();
  const { message } = App.useApp();
  const queryClient = useQueryClient();
  // ksqlDB skips KUI's masking, so running needs the cluster's opt-in and admin.
  const isAdmin = can('admin') && (info?.ksqlStatements ?? false);
  const [sql, setSql] = useState('SHOW STREAMS;');
  const [earliest, setEarliest] = useState(true);
  const overview = useQuery({ queryKey: ['ksql', cluster], queryFn: () => fetchKsql(cluster) });

  const run = useMutation({
    mutationFn: async (text: string) => {
      const properties: Record<string, string> = earliest ? { 'auto.offset.reset': 'earliest' } : {};
      return isQuery(text)
        ? { kind: 'query' as const, result: await runKsqlQuery(cluster, text, properties, 100) }
        : { kind: 'statements' as const, answers: await runKsqlStatements(cluster, text, properties) };
    },
    onSuccess: (outcome) => {
      if (outcome.kind === 'statements') void queryClient.invalidateQueries({ queryKey: ['ksql', cluster] });
    },
  });
  const terminate = useMutation({
    mutationFn: (id: string) => runKsqlStatements(cluster, `TERMINATE ${id};`, {}),
    onSuccess: (_, id) => {
      void message.success(`Query ${id} terminated`);
      void queryClient.invalidateQueries({ queryKey: ['ksql', cluster] });
    },
    onError: (error) => void message.error(error.message),
  });

  const runText = (text: string) => {
    setSql(text);
    run.mutate(text);
  };
  const topicLink = (topic: string) => (
    <Link to={`/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}`}>{topic}</Link>
  );
  const sourceColumns = [
    { title: 'Name', dataIndex: 'name' },
    { title: 'Topic', dataIndex: 'topic', render: topicLink },
    { title: 'Key', dataIndex: 'keyFormat' },
    { title: 'Value', dataIndex: 'valueFormat' },
    ...(isAdmin
      ? [
          {
            title: '',
            align: 'right' as const,
            render: (_: unknown, source: KsqlSource) => (
              <Button
                size="small"
                onClick={() => {
                  runText(`SELECT * FROM ${source.name} EMIT CHANGES LIMIT 20;`);
                }}
              >
                Query
              </Button>
            ),
          },
        ]
      : []),
  ];

  return (
    <Space direction="vertical" size="large" style={{ width: '100%' }}>
      <Typography.Title level={3} style={{ margin: 0 }}>
        ksqlDB
      </Typography.Title>
      {isAdmin ? (
        <Card size="small">
          <Space direction="vertical" style={{ width: '100%' }}>
            <LazyCodeEditor mode="sql" height="140px" value={sql} onChange={setSql} ariaLabel="ksqlDB statement" />
            <Space wrap>
              <Button
                type="primary"
                icon={<PlayCircleOutlined />}
                loading={run.isPending}
                disabled={sql.trim() === ''}
                onClick={() => {
                  run.mutate(sql);
                }}
              >
                Run
              </Button>
              <Space size={6}>
                <Switch size="small" checked={earliest} onChange={setEarliest} aria-label="Read from the beginning" />
                <Typography.Text>Read from the beginning</Typography.Text>
              </Space>
              <Typography.Text type="secondary">
                SELECT shows up to 100 rows; push queries stop after 10 seconds. ksqlDB skips KUI&apos;s masking: only
                columns named like masked fields are hidden.
              </Typography.Text>
            </Space>
            {run.isError && <Alert type="error" showIcon message={run.error.message} />}
            {run.data?.kind === 'query' && <ResultTable result={run.data.result} />}
            {run.data?.kind === 'statements' && <StatementAnswers answers={run.data.answers} />}
          </Space>
        </Card>
      ) : (
        <Alert
          type="info"
          showIcon
          message={
            info?.ksqlStatements
              ? 'Running statements and queries needs the admin role.'
              : 'Running statements and queries is off on this cluster.'
          }
          description="ksqlDB reads and writes topics with its own rights, so KUI's masking and protected topics do not hold there. An operator can allow it for admins with ksqldb.bypassMasking."
        />
      )}
      {overview.isError && <Alert type="error" showIcon message={overview.error.message} />}
      <Tabs
        items={[
          {
            key: 'streams',
            label: `Streams (${String(overview.data?.streams.length ?? 0)})`,
            children: (
              <Table<KsqlSource>
                rowKey="name"
                size="small"
                loading={overview.isLoading}
                dataSource={overview.data?.streams}
                columns={sourceColumns}
                pagination={false}
              />
            ),
          },
          {
            key: 'tables',
            label: `Tables (${String(overview.data?.tables.length ?? 0)})`,
            children: (
              <Table<KsqlSource>
                rowKey="name"
                size="small"
                loading={overview.isLoading}
                dataSource={overview.data?.tables}
                columns={sourceColumns}
                pagination={false}
              />
            ),
          },
          {
            key: 'queries',
            label: `Queries (${String(overview.data?.queries.length ?? 0)})`,
            children: (
              <Table<KsqlQuery>
                rowKey="id"
                size="small"
                loading={overview.isLoading}
                dataSource={overview.data?.queries}
                pagination={false}
                columns={[
                  { title: 'ID', dataIndex: 'id' },
                  { title: 'State', dataIndex: 'state', render: (state: string) => <Tag>{state}</Tag> },
                  {
                    title: 'Writes to',
                    dataIndex: 'sinks',
                    render: (sinks: string[] | null) => (sinks ?? []).join(', '),
                  },
                  {
                    title: 'Statement',
                    dataIndex: 'queryString',
                    ellipsis: true,
                    render: (text: string) => (
                      <Tooltip title={text}>
                        <span style={{ fontFamily: 'monospace' }}>{text}</span>
                      </Tooltip>
                    ),
                  },
                  ...(isAdmin
                    ? [
                        {
                          title: '',
                          align: 'right' as const,
                          render: (_: unknown, query: KsqlQuery) => (
                            <Popconfirm
                              title={`Terminate ${query.id}?`}
                              description="The query stops writing; its stream or table stays."
                              okText="Terminate"
                              okButtonProps={{ danger: true }}
                              onConfirm={() => {
                                terminate.mutate(query.id);
                              }}
                            >
                              <Button size="small" danger>
                                Terminate
                              </Button>
                            </Popconfirm>
                          ),
                        },
                      ]
                    : []),
                ]}
              />
            ),
          },
        ]}
      />
    </Space>
  );
}
