import type { z } from 'zod';

import { ApiError, NetworkError } from './errors';

const API_BASE = '/api/v1';

/** Sends the browser to the SSO login and comes back to the current page. */
function redirectToLogin(): void {
  window.location.assign(`/auth/login?rd=${encodeURIComponent(window.location.pathname + window.location.search)}`);
}

/** Sends `body` as JSON with POST when given, GET otherwise. */
export async function apiRequest<T>(path: string, schema: z.ZodType<T>, body?: unknown): Promise<T> {
  if (!path.startsWith('/')) {
    throw new TypeError('API path must start with /.');
  }

  let response: Response;
  try {
    response = await fetch(
      `${API_BASE}${path}`,
      body === undefined
        ? { headers: { Accept: 'application/json' }, credentials: 'same-origin' }
        : {
            method: 'POST',
            headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body: JSON.stringify(body),
          }
    );
  } catch (cause) {
    throw new NetworkError({ cause });
  }

  const result: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    if (response.status === 401) redirectToLogin();
    const message =
      typeof result === 'object' && result !== null && 'error' in result && typeof result.error === 'string'
        ? result.error
        : `Backend returned HTTP ${String(response.status)}`;
    throw new ApiError(message, response.status);
  }

  return schema.parse(result);
}
