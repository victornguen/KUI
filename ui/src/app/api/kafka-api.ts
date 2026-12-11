import { apiRequest } from '@/shared/api';

import {
  checkQuerySchema,
  clustersSchema,
  kafkaMessagesSchema,
  meSchema,
  producedSchema,
  topicsSchema,
} from './schemas';

export interface MessagesQuery {
  cluster: string;
  topic: string;
  partition?: number | undefined;
  from?: string | undefined;
  offset?: number | undefined;
  timestamp?: string | undefined;
  limit?: number | undefined;
  q?: string | undefined;
  scan?: number | undefined;
}

export function fetchMe() {
  return apiRequest('/me', meSchema);
}

export function fetchClusters() {
  return apiRequest('/clusters', clustersSchema).then((result) => result.items);
}

export function fetchTopics(cluster: string) {
  return apiRequest(`/clusters/${encodeURIComponent(cluster)}/topics`, topicsSchema).then((result) => result.items);
}

export function fetchMessages({ cluster, topic, partition, from, offset, timestamp, limit, q, scan }: MessagesQuery) {
  const params = new URLSearchParams();
  const search = q ? { q, scan } : {};
  for (const [name, value] of Object.entries({ partition, from, offset, timestamp, limit, ...search })) {
    if (value !== undefined && value !== '') params.set(name, String(value));
  }
  const path = `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/messages`;
  return apiRequest(`${path}?${params.toString()}`, kafkaMessagesSchema);
}

export interface ProduceRequest {
  key: string | null;
  value: string | null;
  headers: { key: string; value: string }[];
}

export function produceMessage(cluster: string, topic: string, message: ProduceRequest) {
  const path = `/clusters/${encodeURIComponent(cluster)}/topics/${encodeURIComponent(topic)}/messages`;
  return apiRequest(path, producedSchema, message);
}

export function checkQuery(q: string) {
  const params = new URLSearchParams({ q });
  return apiRequest(`/query/check?${params.toString()}`, checkQuerySchema).then((result) => result.error ?? null);
}
