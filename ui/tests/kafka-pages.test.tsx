import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';

import { App } from '@/app/App';
import { AppProviders } from '@/app/AppProviders';
import { spread } from '@/app/kafka/MoveReplicasModal';
import type { CodeEditorProps } from '@/shared/ui/CodeEditor';

// ACE needs a real browser; a textarea with the same props stands in for it.
vi.mock('@/shared/ui/CodeEditor', () => ({
  default: ({ value, onChange, ariaLabel }: CodeEditorProps) => (
    <textarea
      aria-label={ariaLabel}
      value={value ?? ''}
      onChange={(event) => {
        onChange?.(event.target.value);
      }}
    />
  ),
}));

const CLUSTERS = {
  items: [
    { name: 'local', role: 'admin', schemaRegistry: true, connect: true, ksqldb: true, ksqlStatements: true },
    { name: 'prod', role: 'viewer' },
  ],
};

const results: Record<string, unknown> = {
  '/api/v1/me': { authEnabled: true, email: 'user@example.com' },
  '/api/v1/clusters': CLUSTERS,
  '/api/v1/clusters/local/topics/demo_topic': {
    topic: { name: 'demo_topic', internal: false, partitions: [{ id: 0, low: 10, high: 25 }], replicationFactor: 1 },
    configs: [
      { name: 'retention.ms', value: '1000', source: 'DYNAMIC_TOPIC_CONFIG', isDefault: false, sensitive: false },
    ],
    consumers: [{ group: 'billing', state: 'Stable', lag: 7 }],
  },
  '/api/v1/clusters/local/groups': {
    items: [
      {
        name: 'billing',
        state: 'Empty',
        protocolType: 'consumer',
        protocol: '',
        coordinator: 1,
        members: [],
        topicLag: { demo_topic: 7 },
        lag: 7,
      },
    ],
  },
  '/api/v1/clusters/local/groups/billing': {
    name: 'billing',
    state: 'Empty',
    protocolType: 'consumer',
    protocol: '',
    coordinator: 1,
    members: [],
    topicLag: { demo_topic: 7 },
    lag: 7,
    offsets: [{ topic: 'demo_topic', partition: 0, committed: 18, start: 10, end: 25, lag: 7 }],
  },
  '/api/v1/clusters/local/topics': {
    items: [
      { name: 'demo_topic', internal: false, partitions: [{ id: 0, low: 10, high: 25 }] },
      { name: 'other_topic', internal: false, partitions: [{ id: 0, low: 0, high: 3 }] },
    ],
  },
  '/api/v1/clusters/local/topics/demo_topic/messages': {
    items: [
      {
        partition: 0,
        offset: 24,
        timestamp: '2026-01-01T10:00:00.000Z',
        key: { text: 'k1' },
        value: { text: '{"hello": "world"}' },
        headers: [{ key: 'source', value: { text: 'billing' } }],
      },
    ],
    scanned: 15,
    complete: true,
  },
  '/api/v1/clusters/local/schemas': {
    items: [{ name: 'orders-value', type: 'AVRO', version: 2, id: 7 }],
  },
  '/api/v1/clusters/local/schemas/orders-value': {
    name: 'orders-value',
    type: 'AVRO',
    version: 2,
    id: 7,
    versions: [1, 2],
    schema: '{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}',
    compatibility: 'BACKWARD',
  },
  '/api/v1/clusters/local/topics/avro_topic': {
    topic: { name: 'avro_topic', internal: false, partitions: [{ id: 0, low: 0, high: 1 }], replicationFactor: 1 },
    configs: [],
    consumers: [],
  },
  '/api/v1/clusters/local/topics/avro_topic/messages': {
    items: [
      {
        partition: 0,
        offset: 0,
        timestamp: '2026-01-01T10:00:00.000Z',
        key: { text: 'order-1' },
        value: { text: '{"id":1}' },
        headers: [],
        valueSchema: { id: 7, type: 'AVRO', subject: 'orders-value' },
      },
    ],
    scanned: 1,
    complete: true,
  },
  '/api/v1/clusters/local/connect': {
    items: [
      {
        name: 'main',
        connectors: [
          {
            name: 'orders-archive',
            type: 'sink',
            config: { 'connector.class': 'org.example.FileSink', topics: 'orders' },
            connector: { state: 'RUNNING', worker_id: 'w1' },
            tasks: [
              { id: 0, state: 'RUNNING', worker_id: 'w1' },
              { id: 1, state: 'FAILED', worker_id: 'w1', trace: 'boom' },
            ],
          },
        ],
      },
    ],
  },
  '/api/v1/clusters/local/connect/main/connectors/orders-archive': {
    name: 'orders-archive',
    type: 'sink',
    config: { 'connector.class': 'org.example.FileSink', 'db.password': '******', topics: 'orders' },
    connector: { state: 'RUNNING', worker_id: 'w1' },
    tasks: [{ id: 0, state: 'RUNNING', worker_id: 'w1' }],
    topics: ['orders'],
  },
  '/api/v1/clusters/local/security/acls': {
    enabled: true,
    items: [
      {
        principal: 'User:billing',
        host: '*',
        resourceType: 'TOPIC',
        resourceName: 'orders',
        pattern: 'LITERAL',
        operation: 'READ',
        permission: 'ALLOW',
      },
    ],
  },
  '/api/v1/clusters/prod/security/acls': { enabled: false, items: [] },
  '/api/v1/clusters/local/security/quotas': {
    items: [{ entity: [{ type: 'user', name: 'alice' }], values: { producer_byte_rate: 1048576 } }],
  },
  '/api/v1/clusters/local/security/users': {
    items: [{ user: 'billing', mechanisms: [{ mechanism: 'SCRAM-SHA-512', iterations: 8192 }] }],
  },
  '/api/v1/addons': {
    items: [
      { name: 'chat', title: 'Chat', clusters: ['local'], settings: {} },
      { name: 'other', title: 'Elsewhere', clusters: ['prod'], settings: {} },
    ],
  },
  '/api/v1/query/check': { error: { position: 3, message: 'unclosed quote' } },
  '/api/v1/clusters/local/overview': {
    id: 'demo-cluster',
    controller: 1,
    brokers: [{ id: 1, host: 'kafka', port: 9092, controller: true, size: 1024, leaders: 4, replicas: 4 }],
    topics: 2,
    partitions: 4,
    underReplicated: 0,
    offline: 0,
  },
  '/api/v1/clusters/local/ksql': {
    streams: [{ name: 'ORDERS_STREAM', topic: 'orders', keyFormat: 'KAFKA', valueFormat: 'JSON', isWindowed: false }],
    tables: [],
    queries: [{ id: 'CSAS_BIG_1', queryString: 'CREATE STREAM BIG AS SELECT ...', sinks: ['BIG'], state: 'RUNNING' }],
  },
  '/api/v1/clusters/local/metrics': {
    enabled: true,
    intervalSeconds: 30,
    times: [1767261600000, 1767261630000, 1767261660000],
    messagesPerSecond: [1, 4.5, 2],
    topics: [{ name: 'demo_topic', values: [1, 4.5, 2] }],
    groups: [{ name: 'billing', values: [10, 20, 35] }],
    topicRates: { demo_topic: 2 },
  },
};

function renderAt(path: string) {
  const fetchMock = vi.fn<typeof fetch>();
  vi.stubGlobal(
    'fetch',
    fetchMock.mockImplementation((input, init) => {
      const url = typeof input === 'string' ? input : '';
      if (init?.method === 'POST' && url.endsWith('/ksql/query')) {
        const rows = {
          queryId: 'q',
          columns: ['ID', 'PASSWORD'],
          types: ['INTEGER', 'STRING'],
          rows: [[7, '***']],
          complete: false,
          stopped: 'rows',
          masked: true,
        };
        return Promise.resolve(new Response(JSON.stringify(rows), { status: 200 }));
      }
      if (init?.method === 'POST' && url.includes('/schemas/')) {
        const created = { name: decodeURIComponent(url.split('/schemas/')[1] ?? ''), version: 1, id: 8 };
        return Promise.resolve(new Response(JSON.stringify(created), { status: 201 }));
      }
      if (init?.method !== undefined && init.method !== 'GET' && !url.endsWith('/messages')) {
        return Promise.resolve(new Response(null, { status: 204 }));
      }
      if (init?.method === 'POST') {
        const produced = { partition: 0, offset: 15, timestamp: '2026-01-01T00:00:00.000Z' };
        return Promise.resolve(new Response(JSON.stringify(produced), { status: 201 }));
      }
      const result = results[url.split('?')[0] ?? ''];
      return Promise.resolve(
        new Response(JSON.stringify(result ?? { error: 'not found' }), { status: result === undefined ? 404 : 200 })
      );
    })
  );
  render(
    <AppProviders>
      <MemoryRouter initialEntries={[path]}>
        <App />
      </MemoryRouter>
    </AppProviders>
  );
  return fetchMock;
}

function requested(fetchMock: ReturnType<typeof vi.fn<typeof fetch>>, path: string): URL[] {
  return fetchMock.mock.calls
    .map(([input]) => new URL(typeof input === 'string' ? input : '', 'http://localhost'))
    .filter((url) => url.pathname === path);
}

// A page with an antd Table and the search panel renders slowly in jsdom, especially on CI runners.
describe('Kafka pages', { timeout: 30000 }, () => {
  afterEach(() => {
    results['/api/v1/clusters'] = CLUSTERS;
  });

  it('charts messages per second and consumer lag on the overview', async () => {
    renderAt('/clusters/local/overview');

    expect(await screen.findByRole('img', { name: 'Messages produced per second in the cluster' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'billing' })).toBeInTheDocument();
    expect(screen.getByText('35')).toBeInTheDocument();
    expect(screen.getAllByText('2/s').length).toBeGreaterThan(0);
  });

  it('shows an addon of the cluster in the menu and in a frame', async () => {
    renderAt('/clusters/local/addons/chat');

    const frame = await screen.findByTitle('Chat');
    expect(frame).toHaveAttribute('src', '/addons/chat/?cluster=local');
    expect(screen.getByRole('link', { name: 'Chat' })).toHaveAttribute('href', '/clusters/local/addons/chat');
    expect(screen.queryByRole('link', { name: 'Elsewhere' })).not.toBeInTheDocument();
  });

  it('lists ksqlDB streams and runs a query from a stream', async () => {
    const fetchMock = renderAt('/clusters/local/ksql');

    fireEvent.click(await screen.findByRole('button', { name: 'Query' }));

    expect(await screen.findByText('Stopped at the row limit')).toBeInTheDocument();
    expect(screen.getByText('Masked')).toBeInTheDocument();
    expect(screen.getByText('***')).toBeInTheDocument();
    const call = fetchMock.mock.calls.find(([input]) => typeof input === 'string' && input.endsWith('/ksql/query'));
    expect(JSON.parse(call?.[1]?.body as string)).toMatchObject({
      sql: 'SELECT * FROM ORDERS_STREAM EMIT CHANGES LIMIT 20;',
      properties: { 'auto.offset.reset': 'earliest' },
    });
    expect(screen.getByRole('tab', { name: 'Queries (1)' })).toBeInTheDocument();
  });

  it('only lists ksqlDB objects when the cluster does not allow statements', async () => {
    results['/api/v1/clusters'] = { items: [{ name: 'local', role: 'admin', ksqldb: true, ksqlStatements: false }] };
    renderAt('/clusters/local/ksql');

    expect(await screen.findByText('Running statements and queries is off on this cluster.')).toBeInTheDocument();
    expect(await screen.findByText('ORDERS_STREAM')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Run' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Query' })).not.toBeInTheDocument();
  });

  it('lists topics with the approximate message count', async () => {
    renderAt('/kafka?cluster=local');

    expect(await screen.findByRole('link', { name: 'demo_topic' })).toHaveAttribute(
      'href',
      '/clusters/local/topics/demo_topic'
    );
    expect(screen.getByText('15')).toBeInTheDocument();
  });

  it('shows topic messages and expands the value as a JSON tree', async () => {
    renderAt('/kafka/local/demo_topic');

    expect(await screen.findByText('k1')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /expand row/i }));
    expect(await screen.findByText(/^hello:/)).toBeInTheDocument();
  });

  it('searches by header value from the message details and keeps the search in the URL', async () => {
    const fetchMock = renderAt('/kafka/local/demo_topic');
    const messages = '/api/v1/clusters/local/topics/demo_topic/messages';

    expect(await screen.findByText('k1')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /expand row/i }));
    fireEvent.click(await screen.findByText('Headers (1)'));
    fireEvent.click(await screen.findByRole('button', { name: 'Filter by header source' }));

    expect(await screen.findByText('Found 1 of 15 scanned messages')).toBeInTheDocument();
    const last = requested(fetchMock, messages).at(-1);
    expect(last?.searchParams.get('q')).toBe('header.source="billing"');
    expect(last?.searchParams.get('scan')).toBe('1000');
    expect(last?.searchParams.get('limit')).toBe('10');
  });

  it('blocks the search while a condition is invalid', async () => {
    const fetchMock = renderAt('/kafka/local/demo_topic');
    const messages = '/api/v1/clusters/local/topics/demo_topic/messages';

    expect(await screen.findByText('k1')).toBeInTheDocument();
    const before = requested(fetchMock, messages).length;
    fireEvent.click(screen.getByRole('button', { name: /Condition/ }));
    fireEvent.click(screen.getByRole('button', { name: /Search/ }));

    expect(await screen.findByText('Fix the search conditions')).toBeInTheDocument();
    expect(screen.getByText('Enter a value')).toBeInTheDocument();
    expect(requested(fetchMock, messages)).toHaveLength(before);

    fireEvent.change(screen.getByRole('textbox', { name: 'Value' }), { target: { value: 'billing' } });
    fireEvent.click(screen.getByRole('button', { name: /Search/ }));
    await waitFor(() => {
      expect(requested(fetchMock, messages).at(-1)?.searchParams.get('q')).toBe('header="billing"');
    });
  });

  it('shows the syntax error position in query mode', async () => {
    renderAt('/kafka/local/demo_topic');

    fireEvent.click(await screen.findByText('Query'));
    fireEvent.change(screen.getByRole('textbox', { name: 'Search' }), { target: { value: 'a "b' } });

    expect(await screen.findByText('Character 3: unclosed quote')).toBeInTheDocument();
  });

  it('sends plain text as one quoted phrase', async () => {
    const fetchMock = renderAt('/kafka/local/demo_topic');
    const messages = '/api/v1/clusters/local/topics/demo_topic/messages';

    expect(await screen.findByText('k1')).toBeInTheDocument();
    const input = screen.getByRole('textbox', { name: 'Search' });
    fireEvent.change(input, { target: { value: 'a:b "c"' } });
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter', keyCode: 13 });

    await waitFor(() => {
      expect(requested(fetchMock, messages).at(-1)?.searchParams.get('q')).toBe('"a:b \\"c\\""');
    });
  });

  it('produces a message with a key, a JSON value and headers', async () => {
    const fetchMock = renderAt('/kafka/local/demo_topic');

    fireEvent.click(await screen.findByRole('button', { name: /produce/i }));
    fireEvent.change(screen.getByLabelText('Key'), { target: { value: 'k2' } });
    fireEvent.change(await screen.findByLabelText('Value'), { target: { value: '{"a":1}' } });
    fireEvent.click(screen.getByRole('button', { name: /add header/i }));
    fireEvent.change(screen.getByLabelText('Header name'), { target: { value: 'source' } });
    fireEvent.change(screen.getByLabelText('Header value'), { target: { value: 'kui' } });
    fireEvent.click(screen.getByRole('button', { name: 'Produce' }));

    expect(await screen.findByText('Produced to demo_topic, partition 0 at offset 15')).toBeInTheDocument();
    const post = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
    expect(post?.[0]).toBe('/api/v1/clusters/local/topics/demo_topic/messages');
    expect(JSON.parse(post?.[1]?.body as string)).toEqual({
      partition: null,
      key: 'k2',
      value: '{"a":1}',
      headers: [{ key: 'source', value: 'kui' }],
    });
  });

  it('does not send invalid JSON in JSON mode', async () => {
    const fetchMock = renderAt('/kafka/local/demo_topic');

    fireEvent.click(await screen.findByRole('button', { name: /produce/i }));
    fireEvent.change(await screen.findByLabelText('Value'), { target: { value: '{"a":' } });
    fireEvent.click(screen.getByRole('button', { name: 'Produce' }));

    expect(await screen.findByText(/^Invalid JSON/)).toBeInTheDocument();
    expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(false);
  });

  it('hides Produce on a read-only cluster', async () => {
    results['/api/v1/clusters'] = { items: [{ name: 'local', role: 'viewer' }] };
    renderAt('/kafka/local/demo_topic');

    expect(await screen.findByText('k1')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /produce/i })).not.toBeInTheDocument();
  });

  it('lists consumer groups with their lag', async () => {
    renderAt('/clusters/local/groups');

    expect(await screen.findByRole('link', { name: 'billing' })).toHaveAttribute(
      'href',
      '/clusters/local/groups/billing'
    );
    expect(screen.getByText('Empty')).toBeInTheDocument();
    expect(screen.getByText('7')).toBeInTheDocument();
  });

  it('resets the offsets of an inactive group', async () => {
    const fetchMock = renderAt('/clusters/local/groups/billing');

    fireEvent.click(await screen.findByRole('button', { name: /reset offsets/i }));
    fireEvent.click(await screen.findByRole('radio', { name: 'Latest' }));
    fireEvent.click(screen.getByRole('button', { name: 'Reset' }));

    await waitFor(() => {
      const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
      expect(call?.[0]).toBe('/api/v1/clusters/local/groups/billing/reset');
      expect(JSON.parse(call?.[1]?.body as string)).toEqual({ topic: 'demo_topic', partitions: [], to: 'latest' });
    });
  });

  it('creates a topic with settings', async () => {
    const fetchMock = renderAt('/clusters/local/topics');

    fireEvent.click(await screen.findByRole('button', { name: /create topic/i }));
    fireEvent.change(screen.getByLabelText('Name'), { target: { value: 'audit' } });
    fireEvent.click(screen.getByRole('button', { name: /add setting/i }));
    fireEvent.change(screen.getByRole('combobox', { name: 'Setting name' }), { target: { value: 'retention.ms' } });
    fireEvent.change(screen.getByLabelText('Setting value'), { target: { value: '60000' } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));

    await waitFor(() => {
      const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
      expect(call?.[0]).toBe('/api/v1/clusters/local/topics');
      expect(JSON.parse(call?.[1]?.body as string)).toEqual({
        name: 'audit',
        partitions: 3,
        replicationFactor: -1,
        configs: { 'retention.ms': '60000' },
      });
    });
  });

  it('hides admin actions from viewers', async () => {
    results['/api/v1/clusters'] = { items: [{ name: 'local', role: 'viewer' }] };
    renderAt('/clusters/local/topics');

    expect(await screen.findByRole('link', { name: 'demo_topic' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /create topic/i })).not.toBeInTheDocument();
  });

  it('streams new messages in live mode', async () => {
    const sources: { url: string; emit: (type: string, data: unknown) => void; closed: boolean }[] = [];
    class FakeEventSource {
      private readonly listeners = new Map<string, (event: MessageEvent<string>) => void>();
      readonly record = {
        url: '',
        closed: false,
        emit: (type: string, data: unknown) => {
          this.listeners.get(type)?.(new MessageEvent(type, { data: JSON.stringify(data) }));
        },
      };
      constructor(url: string) {
        this.record.url = url;
        sources.push(this.record);
      }
      addEventListener(type: string, listener: (event: MessageEvent<string>) => void) {
        this.listeners.set(type, listener);
      }
      close() {
        this.record.closed = true;
      }
    }
    vi.stubGlobal('EventSource', FakeEventSource);
    renderAt('/clusters/local/topics/demo_topic');

    fireEvent.click(await screen.findByText('Live', { selector: 'button span' }));
    await waitFor(() => {
      expect(sources).toHaveLength(1);
    });
    expect(sources[0]?.url).toBe('/api/v1/clusters/local/topics/demo_topic/tail?');
    act(() => {
      sources[0]?.emit('ready', {});
      sources[0]?.emit('messages', {
        items: [
          {
            partition: 0,
            offset: 99,
            timestamp: '2026-01-01T11:00:00.000Z',
            key: { text: 'live-key' },
            value: null,
            headers: [],
          },
        ],
        skipped: 3,
      });
    });

    expect(await screen.findByText('live-key')).toBeInTheDocument();
    expect(screen.getByText(/Live: 1 new messages, 3 more skipped/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /stop live/i }));
    expect(sources[0]?.closed).toBe(true);
  });

  it('browses schemas and changes compatibility', async () => {
    const fetchMock = renderAt('/clusters/local/topics');

    fireEvent.click(await screen.findByRole('link', { name: 'Schemas' }));
    fireEvent.click(await screen.findByRole('link', { name: 'orders-value' }));
    const schema = await screen.findByLabelText<HTMLTextAreaElement>('Schema');
    expect(schema.value).toContain('"name": "Order"');
    expect(screen.getByText('2 (latest)')).toBeInTheDocument();

    fireEvent.mouseDown(screen.getByRole('combobox', { name: 'Compatibility' }));
    fireEvent.click(await screen.findByTitle('FULL'));
    await waitFor(() => {
      expect(requested(fetchMock, '/api/v1/clusters/local/schemas/orders-value/compatibility')).toHaveLength(1);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({ compatibility: 'FULL' });
  });

  it('registers a new subject', async () => {
    const fetchMock = renderAt('/clusters/local/schemas');

    fireEvent.click(await screen.findByRole('button', { name: /new subject/i }));
    fireEvent.change(await screen.findByPlaceholderText('orders-value'), { target: { value: 'payments-value' } });
    fireEvent.click(screen.getByRole('button', { name: 'Register' }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
    expect(call?.[0]).toBe('/api/v1/clusters/local/schemas/payments-value');
    const body = JSON.parse(call?.[1]?.body as string) as { type: string; schema: string };
    expect(body.type).toBe('AVRO');
    expect(body.schema).toContain('"record"');
  });

  it('hides the schema menu without a registry', async () => {
    renderAt('/clusters/prod/topics');

    expect(await screen.findByRole('link', { name: 'Consumer groups' })).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Schemas' })).not.toBeInTheDocument();
  });

  it('resends schema-decoded messages encoded with their schema', async () => {
    const fetchMock = renderAt('/clusters/local/topics/avro_topic');

    expect(await screen.findByText('order-1')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /expand row/i }));
    expect(await screen.findByText('Value: orders-value')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Edit and resend' }));
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText('orders-value · AVRO')).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole('button', { name: 'Produce' }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
    const body = JSON.parse(call?.[1]?.body as string) as { value: string; valueSchema?: { subject: string } };
    expect(body.valueSchema?.subject).toBe('orders-value');
    expect(JSON.parse(body.value)).toEqual({ id: 1 });
  });

  it('does not resend masked messages', async () => {
    const original = results['/api/v1/clusters/local/topics/avro_topic/messages'] as { items: object[] };
    results['/api/v1/clusters/local/topics/avro_topic/messages'] = {
      items: [{ ...original.items[0], masked: true }],
      scanned: 1,
      complete: true,
    };
    try {
      renderAt('/clusters/local/topics/avro_topic');
      expect(await screen.findByText('order-1')).toBeInTheDocument();
      expect(screen.getByRole('button', { name: 'Edit and resend' })).toBeDisabled();
    } finally {
      results['/api/v1/clusters/local/topics/avro_topic/messages'] = original;
    }
  });

  it('lists connectors and pauses one', async () => {
    const fetchMock = renderAt('/clusters/local/topics');

    fireEvent.click(await screen.findByRole('link', { name: 'Kafka Connect' }));
    expect(await screen.findByText('1 failed')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('link', { name: 'orders-archive' }));
    fireEvent.click(await screen.findByRole('button', { name: /pause/i }));

    await waitFor(() => {
      expect(requested(fetchMock, '/api/v1/clusters/local/connect/main/connectors/orders-archive/pause')).toHaveLength(
        1
      );
    });
  });

  it('saves connector settings with masked secrets left as they are', async () => {
    const fetchMock = renderAt('/clusters/local/connect/main/orders-archive');

    const editor = await screen.findByLabelText<HTMLTextAreaElement>('Connector settings');
    expect(editor.value).toContain('"db.password": "******"');
    fireEvent.change(editor, { target: { value: editor.value.replace('"orders"', '"orders,payments"') } });
    fireEvent.click(screen.getByRole('button', { name: /save/i }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'PUT')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({
      'connector.class': 'org.example.FileSink',
      'db.password': '******',
      topics: 'orders,payments',
    });
  });

  it('creates an ACL', async () => {
    const fetchMock = renderAt('/clusters/local/security');

    expect(await screen.findByText('User:billing')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /new acl/i }));
    const dialog = within(await screen.findByRole('dialog'));
    fireEvent.change(dialog.getByLabelText('Principal'), { target: { value: 'User:analytics' } });
    fireEvent.change(dialog.getByLabelText('Name'), { target: { value: 'payments' } });
    fireEvent.click(screen.getByRole('button', { name: 'Create' }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'POST')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'POST');
    expect(call?.[0]).toBe('/api/v1/clusters/local/security/acls');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({
      principal: 'User:analytics',
      host: '*',
      resourceType: 'TOPIC',
      resourceName: 'payments',
      pattern: 'LITERAL',
      operation: 'READ',
      permission: 'ALLOW',
    });
  });

  it('explains that ACLs are off without an authorizer', async () => {
    renderAt('/clusters/prod/security');

    expect(await screen.findByText('ACLs are off')).toBeInTheDocument();
  });

  it('sets a SCRAM password', async () => {
    const fetchMock = renderAt('/clusters/local/security?tab=users');

    fireEvent.click(await screen.findByRole('button', { name: /password/i }));
    fireEvent.change(await screen.findByLabelText('Password'), { target: { value: 'long-enough-1' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'PUT')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT');
    expect(call?.[0]).toBe('/api/v1/clusters/local/security/users/billing');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({ mechanism: 'SCRAM-SHA-512', password: 'long-enough-1' });
  });

  it('changes a client quota', async () => {
    const fetchMock = renderAt('/clusters/local/security?tab=quotas');

    expect(await screen.findByText('user=alice')).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /edit/i }));
    fireEvent.change(await screen.findByLabelText('Fetch, bytes/s'), { target: { value: '2048' } });
    fireEvent.click(screen.getByRole('button', { name: 'Save' }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'PUT')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT');
    expect(call?.[0]).toBe('/api/v1/clusters/local/security/quotas');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({
      entity: [{ type: 'user', name: 'alice' }],
      values: { producer_byte_rate: 1048576, consumer_byte_rate: 2048 },
    });
  });

  it('moves the replicas of a partition', async () => {
    const fetchMock = renderAt('/clusters/local/topics/demo_topic?tab=partitions');

    fireEvent.click(await screen.findByRole('button', { name: /move replicas/i }));
    const dialog = within(await screen.findByRole('dialog'));
    await waitFor(() => {
      expect(dialog.getByRole('button', { name: /spread over all brokers/i })).toBeEnabled();
    });
    fireEvent.click(dialog.getByRole('button', { name: /spread over all brokers/i }));
    fireEvent.click(dialog.getByRole('button', { name: /move 1 partition/i }));

    await waitFor(() => {
      expect(fetchMock.mock.calls.some(([, init]) => init?.method === 'PUT')).toBe(true);
    });
    const call = fetchMock.mock.calls.find(([, init]) => init?.method === 'PUT');
    expect(call?.[0]).toBe('/api/v1/clusters/local/topics/demo_topic/replicas');
    expect(JSON.parse(call?.[1]?.body as string)).toEqual({ replicas: { '0': [1] } });
  });

  it('spreads replicas round robin over the brokers', () => {
    expect(spread([0, 1, 2], [3, 1, 2], 2)).toEqual({ 0: [1, 2], 1: [2, 3], 2: [3, 1] });
    expect(spread([0], [1], 3)).toEqual({ 0: [1] });
  });
});
