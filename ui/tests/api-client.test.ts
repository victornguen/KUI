import { z } from 'zod';

import { ApiError, apiRequest, NetworkError } from '@/shared/api';

function response(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

describe('apiRequest', () => {
  it('parses a successful response with the schema', async () => {
    const fetchMock = vi.fn<typeof fetch>().mockResolvedValue(response({ value: 'ok' }));
    vi.stubGlobal('fetch', fetchMock);

    await expect(apiRequest('/example', z.object({ value: z.literal('ok') }))).resolves.toEqual({ value: 'ok' });
    expect(fetchMock.mock.calls[0]?.[0]).toBe('/api/v1/example');
  });

  it('rejects a path outside the API base', async () => {
    await expect(apiRequest('https://attacker.invalid', z.unknown())).rejects.toThrow(TypeError);
  });

  it('normalizes a network error', async () => {
    vi.stubGlobal('fetch', vi.fn<typeof fetch>().mockRejectedValue(new Error('offline')));
    await expect(apiRequest('/example', z.unknown())).rejects.toBeInstanceOf(NetworkError);
  });

  it('uses the error message of the backend', async () => {
    vi.stubGlobal('fetch', vi.fn<typeof fetch>().mockResolvedValue(response({ error: 'Kafka is unavailable' }, 503)));
    await expect(apiRequest('/example', z.unknown())).rejects.toMatchObject({
      status: 503,
      message: 'Kafka is unavailable',
    });
  });

  it('redirects to the SSO login on 401', async () => {
    const assign = vi.fn();
    vi.stubGlobal('location', { pathname: '/kafka/local', search: '?q=1', assign });
    vi.stubGlobal('fetch', vi.fn<typeof fetch>().mockResolvedValue(response({ error: 'login required' }, 401)));

    await expect(apiRequest('/example', z.unknown())).rejects.toBeInstanceOf(ApiError);
    expect(assign).toHaveBeenCalledWith('/auth/login?rd=%2Fkafka%2Flocal%3Fq%3D1');
  });
});
