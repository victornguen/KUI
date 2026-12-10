import type { BaseRecord, DataProvider, GetListParams } from '@refinedev/core';

import { fetchClusters, fetchMessages, fetchTopics, type MessagesQuery } from '../api/kafka-api';

function unsupported(): never {
  throw new Error('dataProvider supports getList only');
}

async function listOf(params: GetListParams): Promise<{ data: BaseRecord[]; [key: string]: unknown }> {
  const meta = params.meta ?? {};
  switch (params.resource) {
    case 'clusters':
      return { data: (await fetchClusters()).map((item) => ({ id: item.name, ...item })) };
    case 'topics':
      return { data: (await fetchTopics(String(meta.cluster))).map((item) => ({ id: item.name, ...item })) };
    case 'messages': {
      const { items, scanned, complete, limit_reached } = await fetchMessages(meta as unknown as MessagesQuery);
      const data = items.map((item) => ({ id: `${String(item.partition)}:${String(item.offset)}`, ...item }));
      return { data, scanned, complete, limitReached: limit_reached };
    }
    default:
      return unsupported();
  }
}

export const dataProvider: DataProvider = {
  getList: async (params) => {
    const { data, ...extra } = await listOf(params);
    return { ...extra, data: data as never, total: data.length };
  },
  getOne: unsupported,
  create: unsupported,
  update: unsupported,
  deleteOne: unsupported,
  getApiUrl: () => '/api/v1',
};
