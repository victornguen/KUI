import type { z } from 'zod';

import { ApiError, NetworkError } from './errors';

const API_BASE = '/api/v1';

/** Sends the browser to the SSO login and comes back to the current page. */
function redirectToLogin(): void {
  window.location.assign(`/auth/login?rd=${encodeURIComponent(window.location.pathname + window.location.search)}`);
}

export async function apiRequest<T>(path: string, schema: z.ZodType<T>): Promise<T> {
  if (!path.startsWith('/')) {
    throw new TypeError('API path must start with /.');
  }

  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, {
      headers: { Accept: 'application/json' },
      credentials: 'same-origin',
    });
  } catch (cause) {
    throw new NetworkError({ cause });
  }

  const body: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    if (response.status === 401) redirectToLogin();
    const message =
      typeof body === 'object' && body !== null && 'error' in body && typeof body.error === 'string'
        ? body.error
        : `Backend returned HTTP ${String(response.status)}`;
    throw new ApiError(message, response.status);
  }

  return schema.parse(body);
}
