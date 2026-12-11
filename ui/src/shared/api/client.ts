import type { z } from 'zod';

import { ApiError, NetworkError } from './errors';

const API_BASE = '/api/v1';

/** Sends the browser to the SSO login and comes back to the current page. */
function redirectToLogin(): void {
  window.location.assign(`/auth/login?rd=${encodeURIComponent(window.location.pathname + window.location.search)}`);
}

export interface RequestOptions {
  method: 'POST' | 'PUT' | 'PATCH' | 'DELETE';
  /** Sent as JSON; an empty object when absent. */
  body?: unknown;
}

/**
 * GET by default. Changes always send JSON: the backend refuses other content
 * types, which keeps other sites from posting forms here.
 */
export async function apiRequest<T>(path: string, schema: z.ZodType<T>, options?: RequestOptions): Promise<T> {
  if (!path.startsWith('/')) {
    throw new TypeError('API path must start with /.');
  }

  let response: Response;
  try {
    response = await fetch(
      `${API_BASE}${path}`,
      options === undefined
        ? { headers: { Accept: 'application/json' }, credentials: 'same-origin' }
        : {
            method: options.method,
            headers: { Accept: 'application/json', 'Content-Type': 'application/json' },
            credentials: 'same-origin',
            body: JSON.stringify(options.body ?? {}),
          }
    );
  } catch (cause) {
    throw new NetworkError({ cause });
  }

  const result: unknown = response.status === 204 ? null : await response.json().catch(() => null);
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
