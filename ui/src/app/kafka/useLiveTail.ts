import { useEffect, useState } from 'react';

import { kafkaMessagesSchema } from '../api/schemas';
import type { MessageRow } from './MessagesView';

const MAX_ROWS = 500;
const batchSchema = kafkaMessagesSchema.pick({ items: true }).extend({ skipped: kafkaMessagesSchema.shape.scanned });

export interface LiveTail {
  rows: MessageRow[];
  skipped: number;
  status: 'connecting' | 'live' | 'error';
  error: string | null;
}

/** Streams new messages over server-sent events; keeps the newest 500. */
const INITIAL: LiveTail = { rows: [], skipped: 0, status: 'connecting', error: null };

export function useLiveTail(url: string | null): LiveTail {
  // State belongs to one URL: a new URL starts from INITIAL without a reset in the effect.
  const [state, setState] = useState<LiveTail & { url: string | null }>({ ...INITIAL, url: null });

  useEffect(() => {
    if (url === null) return;
    const update = (change: (current: LiveTail) => Partial<LiveTail>) => {
      setState((current) => {
        const base = current.url === url ? current : { ...INITIAL, url };
        return { ...base, ...change(base) };
      });
    };
    const source = new EventSource(url);
    source.addEventListener('ready', () => {
      update(() => ({ status: 'live' }));
    });
    source.addEventListener('messages', (event) => {
      const batch = batchSchema.parse(JSON.parse((event as MessageEvent<string>).data));
      const fresh = batch.items
        .map((item) => ({ ...item, id: `${String(item.partition)}:${String(item.offset)}` }))
        .reverse();
      update((current) => ({
        rows: [...fresh, ...current.rows].slice(0, MAX_ROWS),
        skipped: current.skipped + batch.skipped,
      }));
    });
    source.addEventListener('error', (event) => {
      const data = (event as MessageEvent<string | undefined>).data;
      // EventSource retries a dropped stream by itself, but gives up for good
      // on an error answer (429 too many tails, 404, 401 after logout).
      let message =
        source.readyState === EventSource.CLOSED
          ? 'Live tail stopped: the server refused it (too many open tails, a missing topic or an expired login). Press Stop live and Live to retry.'
          : 'Connection lost, reconnecting…';
      if (data) {
        try {
          message = (JSON.parse(data) as { error?: string }).error ?? message;
        } catch {
          // keep the generic message
        }
        source.close();
      }
      update(() => ({ status: 'error', error: message }));
    });
    return () => {
      source.close();
    };
  }, [url]);

  return state.url === url ? state : INITIAL;
}
