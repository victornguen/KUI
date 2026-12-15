import { apiRequest } from '@/shared/api';

import { z } from 'zod';

import {
  type Acl,
  aclsSchema,
  checkQuerySchema,
  clustersSchema,
  configsSchema,
  connectClustersSchema,
  connectorSchema,
  groupSchema,
  groupsSchema,
  kafkaMessagesSchema,
  ksqlOverviewSchema,
  ksqlResultSchema,
  ksqlStatementsSchema,
  meSchema,
  addonsSchema,
  metricsSchema,
  overviewSchema,
  pluginsSchema,
  producedSchema,
  scramUsersSchema,
  quotasSchema,
  type QuotaEntity,
  subjectSchema,
  subjectsSchema,
  topicDetailSchema,
  topicsSchema,
} from './schemas';

const done = z.unknown();
const enc = encodeURIComponent;
const clusterPath = (cluster: string) => `/clusters/${enc(cluster)}`;
const topicPath = (cluster: string, topic: string) => `${clusterPath(cluster)}/topics/${enc(topic)}`;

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

export function fetchAddons() {
  return apiRequest('/addons', addonsSchema);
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

/** A Schema Registry schema to encode a JSON key or value with. */
export interface SchemaChoice {
  subject: string;
  /** Protobuf message full name; the first message when absent. */
  message?: string | undefined;
}

export interface ProduceRequest {
  partition?: number | null;
  key: string | null;
  value: string | null;
  headers: { key: string; value: string }[];
  keySchema?: SchemaChoice | undefined;
  valueSchema?: SchemaChoice | undefined;
  /** Encode with the topic's configured format. */
  keySerde?: boolean | undefined;
  valueSerde?: boolean | undefined;
}

export function produceMessage(cluster: string, topic: string, message: ProduceRequest) {
  return apiRequest(`${topicPath(cluster, topic)}/messages`, producedSchema, { method: 'POST', body: message });
}

export function copyMessage(cluster: string, topic: string, partition: number, offset: number, target: string) {
  const path = `${topicPath(cluster, topic)}/messages/${String(partition)}/${String(offset)}/copy`;
  return apiRequest(path, producedSchema, { method: 'POST', body: { topic: target } });
}

export function fetchOverview(cluster: string) {
  return apiRequest(`${clusterPath(cluster)}/overview`, overviewSchema);
}

export function fetchBrokerConfig(cluster: string, broker: number) {
  return apiRequest(`${clusterPath(cluster)}/brokers/${String(broker)}/config`, configsSchema).then((r) => r.items);
}

export function fetchTopic(cluster: string, topic: string) {
  return apiRequest(topicPath(cluster, topic), topicDetailSchema);
}

export interface NewTopic {
  name: string;
  partitions: number;
  replicationFactor: number;
  configs: Record<string, string>;
}

export function createTopic(cluster: string, topic: NewTopic) {
  return apiRequest(`${clusterPath(cluster)}/topics`, done, { method: 'POST', body: topic });
}

export function deleteTopic(cluster: string, topic: string) {
  return apiRequest(topicPath(cluster, topic), done, { method: 'DELETE' });
}

export function alterTopicConfig(cluster: string, topic: string, set: Record<string, string>, reset: string[]) {
  return apiRequest(`${topicPath(cluster, topic)}/config`, done, { method: 'PATCH', body: { set, reset } });
}

export function setPartitions(cluster: string, topic: string, count: number) {
  return apiRequest(`${topicPath(cluster, topic)}/partitions`, done, { method: 'PUT', body: { count } });
}

/** Places each partition's replicas on the given brokers; the first leads. */
export function moveReplicas(cluster: string, topic: string, replicas: Record<number, number[]>) {
  return apiRequest(`${topicPath(cluster, topic)}/replicas`, done, { method: 'PUT', body: { replicas } });
}

export function cancelMoves(cluster: string, topic: string) {
  return apiRequest(`${topicPath(cluster, topic)}/replicas/cancel`, done, { method: 'POST', body: {} });
}

export function purgeTopic(cluster: string, topic: string, partitions: number[] = []) {
  return apiRequest(`${topicPath(cluster, topic)}/purge`, done, { method: 'POST', body: { partitions } });
}

export function fetchGroups(cluster: string) {
  return apiRequest(`${clusterPath(cluster)}/groups`, groupsSchema).then((r) => r.items);
}

export function fetchGroup(cluster: string, group: string) {
  return apiRequest(`${clusterPath(cluster)}/groups/${enc(group)}`, groupSchema);
}

export interface OffsetReset {
  topic: string;
  partitions: number[];
  to: 'earliest' | 'latest' | 'offset' | 'shift' | 'timestamp';
  offset?: number | undefined;
  timestamp?: string | undefined;
}

export function resetOffsets(cluster: string, group: string, reset: OffsetReset) {
  return apiRequest(`${clusterPath(cluster)}/groups/${enc(group)}/reset`, done, { method: 'POST', body: reset });
}

export function deleteGroup(cluster: string, group: string) {
  return apiRequest(`${clusterPath(cluster)}/groups/${enc(group)}`, done, { method: 'DELETE' });
}

export function checkQuery(q: string) {
  const params = new URLSearchParams({ q });
  return apiRequest(`/query/check?${params.toString()}`, checkQuerySchema).then((result) => result.error ?? null);
}

const subjectPath = (cluster: string, subject: string) => `${clusterPath(cluster)}/schemas/${enc(subject)}`;

export function fetchSubjects(cluster: string) {
  return apiRequest(`${clusterPath(cluster)}/schemas`, subjectsSchema);
}

/** One version of a subject; the latest without a version. */
export function fetchSubject(cluster: string, subject: string, version?: number) {
  return apiRequest(`${subjectPath(cluster, subject)}${version ? `?version=${String(version)}` : ''}`, subjectSchema);
}

export function createSchema(cluster: string, subject: string, body: { type: string; schema: string }) {
  return apiRequest(subjectPath(cluster, subject), subjectSchema, { method: 'POST', body });
}

export function setCompatibility(cluster: string, subject: string, compatibility: string) {
  return apiRequest(`${subjectPath(cluster, subject)}/compatibility`, done, { method: 'PUT', body: { compatibility } });
}

/** Soft-deletes the subject, or only one version of it. */
export function deleteSubject(cluster: string, subject: string, version?: number) {
  return apiRequest(`${subjectPath(cluster, subject)}${version ? `?version=${String(version)}` : ''}`, done, {
    method: 'DELETE',
  });
}

const connectPath = (cluster: string, connect: string) => `${clusterPath(cluster)}/connect/${enc(connect)}`;
const connectorPath = (cluster: string, connect: string, connector: string) =>
  `${connectPath(cluster, connect)}/connectors/${enc(connector)}`;

export function fetchConnectClusters(cluster: string) {
  return apiRequest(`${clusterPath(cluster)}/connect`, connectClustersSchema);
}

export function fetchConnector(cluster: string, connect: string, connector: string) {
  return apiRequest(connectorPath(cluster, connect, connector), connectorSchema);
}

export function fetchPlugins(cluster: string, connect: string) {
  return apiRequest(`${connectPath(cluster, connect)}/plugins`, pluginsSchema);
}

export function createConnector(cluster: string, connect: string, name: string, config: Record<string, string>) {
  return apiRequest(`${connectPath(cluster, connect)}/connectors`, done, { method: 'POST', body: { name, config } });
}

/** Values still equal to the mask keep what the connector has stored. */
export function setConnectorConfig(
  cluster: string,
  connect: string,
  connector: string,
  config: Record<string, string>
) {
  return apiRequest(`${connectorPath(cluster, connect, connector)}/config`, done, { method: 'PUT', body: config });
}

export type ConnectorAction = 'pause' | 'resume' | 'restart' | 'delete';

export function connectorAction(cluster: string, connect: string, connector: string, action: ConnectorAction) {
  return apiRequest(`${connectorPath(cluster, connect, connector)}/${action}`, done, { method: 'POST' });
}

export function restartTask(cluster: string, connect: string, connector: string, task: number) {
  return apiRequest(`${connectorPath(cluster, connect, connector)}/tasks/${String(task)}/restart`, done, {
    method: 'POST',
  });
}

const securityPath = (cluster: string) => `${clusterPath(cluster)}/security`;

export function fetchAcls(cluster: string) {
  return apiRequest(`${securityPath(cluster)}/acls`, aclsSchema);
}

export function createAcl(cluster: string, acl: Acl) {
  return apiRequest(`${securityPath(cluster)}/acls`, done, { method: 'POST', body: acl });
}

export function deleteAcl(cluster: string, acl: Acl) {
  return apiRequest(`${securityPath(cluster)}/acls/delete`, done, { method: 'POST', body: acl });
}

export function fetchScramUsers(cluster: string) {
  return apiRequest(`${securityPath(cluster)}/users`, scramUsersSchema);
}

export function setScramPassword(cluster: string, user: string, body: { mechanism: string; password: string }) {
  return apiRequest(`${securityPath(cluster)}/users/${enc(user)}`, done, { method: 'PUT', body });
}

export function deleteScramUser(cluster: string, user: string) {
  return apiRequest(`${securityPath(cluster)}/users/${enc(user)}`, done, { method: 'DELETE' });
}

export function fetchQuotas(cluster: string) {
  return apiRequest(`${securityPath(cluster)}/quotas`, quotasSchema);
}

/** Sets the given limits of an entity; null removes a limit. */
export function setQuota(cluster: string, entity: QuotaEntity[], values: Record<string, number | null>) {
  return apiRequest(`${securityPath(cluster)}/quotas`, done, { method: 'PUT', body: { entity, values } });
}

/** Sampled metrics of the cluster; topic and group add their series. */
export function fetchMetrics(cluster: string, only: { topic?: string; group?: string } = {}) {
  const params = new URLSearchParams();
  if (only.topic) params.set('topic', only.topic);
  if (only.group) params.set('group', only.group);
  const query = params.toString();
  return apiRequest(`${clusterPath(cluster)}/metrics${query ? `?${query}` : ''}`, metricsSchema);
}

export function fetchKsql(cluster: string) {
  return apiRequest(`${clusterPath(cluster)}/ksql`, ksqlOverviewSchema);
}

/** CREATE, DROP, INSERT, TERMINATE, SHOW and other statements. */
export function runKsqlStatements(cluster: string, ksql: string, properties: Record<string, string>) {
  return apiRequest(`${clusterPath(cluster)}/ksql/statements`, ksqlStatementsSchema, {
    method: 'POST',
    body: { ksql, properties },
  });
}

/** A SELECT; push queries stop after the row limit or 10 seconds. */
export function runKsqlQuery(cluster: string, sql: string, properties: Record<string, string>, limit: number) {
  return apiRequest(`${clusterPath(cluster)}/ksql/query`, ksqlResultSchema, {
    method: 'POST',
    body: { sql, properties, limit },
  });
}
