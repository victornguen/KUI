import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';

import { App } from '@/app/App';
import { AppProviders } from '@/app/AppProviders';

const results: Record<string, unknown> = {
  '/api/v1/me': { authEnabled: true, email: 'user@example.com' },
  '/api/v1/clusters': { items: [{ name: 'local' }, { name: 'prod' }] },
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
  '/api/v1/query/check': { error: { position: 3, message: 'unclosed quote' } },
};

function renderAt(path: string) {
  const fetchMock = vi.fn<typeof fetch>();
  vi.stubGlobal(
    'fetch',
    fetchMock.mockImplementation((input) => {
      const url = typeof input === 'string' ? input : '';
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
  it('lists topics with the approximate message count', async () => {
    renderAt('/kafka?cluster=local');

    expect(await screen.findByRole('link', { name: 'demo_topic' })).toHaveAttribute('href', '/kafka/local/demo_topic');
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
});
