import { z } from 'zod';

export const payloadSchema = z.object({
  text: z.string().optional(),
  base64: z.string().optional(),
});

const list = <T extends z.ZodType>(item: T) =>
  z
    .array(item)
    .nullish()
    .transform((value) => value ?? []);

/** Which Schema Registry schema decoded a key or value to JSON. */
export const schemaRefSchema = z.object({
  id: z.number(),
  type: z.string().optional(),
  subject: z.string().optional(),
  message: z.string().optional(),
  error: z.string().optional(),
});
export type SchemaRef = z.infer<typeof schemaRefSchema>;

/** Which configured serde decoded a key or value. */
export const formatRefSchema = z.object({ name: z.string(), error: z.string().optional() });
export type FormatRef = z.infer<typeof formatRefSchema>;

export const subjectSchema = z.object({
  name: z.string(),
  type: z.string().default('AVRO'),
  version: z.number().default(0),
  id: z.number().default(0),
  versions: z.array(z.number()).default([]),
  schema: z.string().default(''),
  references: z.array(z.object({ name: z.string(), subject: z.string(), version: z.number() })).default([]),
  compatibility: z.string().optional(),
  messages: z.array(z.string()).default([]),
  error: z.string().optional(),
});
export type Subject = z.infer<typeof subjectSchema>;
export const subjectsSchema = z.object({ items: list(subjectSchema) }).transform((body) => body.items);

export const roleSchema = z.enum(['viewer', 'producer', 'admin']).catch('viewer');
export type Role = z.infer<typeof roleSchema>;

export const clustersSchema = z.object({
  items: list(
    z.object({
      name: z.string(),
      role: roleSchema,
      schemaRegistry: z.boolean().default(false),
      connect: z.boolean().default(false),
      ksqldb: z.boolean().default(false),
      ksqlStatements: z.boolean().default(false),
    })
  ),
});

const partitionSchema = z.object({
  id: z.number(),
  low: z.number(),
  high: z.number(),
  leader: z.number().default(-1),
  replicas: list(z.number()),
  isr: list(z.number()),
  size: z.number().default(-1),
  /** Set while a reassignment of the partition is in progress. */
  moving: z.object({ adding: list(z.number()), removing: list(z.number()) }).optional(),
});

/** A key or value format set for the topic in the serdes config. */
const topicFormatSchema = z.object({ name: z.string(), encodable: z.boolean() });
export type TopicFormat = z.infer<typeof topicFormatSchema>;

const topicSchema = z.object({
  name: z.string(),
  internal: z.boolean(),
  partitions: list(partitionSchema),
  replicationFactor: z.number().default(0),
  underReplicated: z.number().default(0),
  size: z.number().default(-1),
  keyFormat: topicFormatSchema.optional(),
  valueFormat: topicFormatSchema.optional(),
});

export const configEntrySchema = z.object({
  name: z.string(),
  value: z.string(),
  source: z.string(),
  isDefault: z.boolean(),
  sensitive: z.boolean(),
});
export type ConfigEntry = z.infer<typeof configEntrySchema>;

export const topicDetailSchema = z.object({
  topic: topicSchema,
  configs: list(configEntrySchema),
  consumers: list(z.object({ group: z.string(), state: z.string(), lag: z.number() })),
});

export const configsSchema = z.object({ items: list(configEntrySchema) });

export const overviewSchema = z.object({
  id: z.string(),
  controller: z.number(),
  topics: z.number(),
  partitions: z.number(),
  underReplicated: z.number(),
  offline: z.number(),
  brokers: list(
    z.object({
      id: z.number(),
      host: z.string(),
      port: z.number(),
      rack: z.string().optional(),
      controller: z.boolean(),
      size: z.number(),
      leaders: z.number(),
      replicas: z.number(),
    })
  ),
});
export type Broker = z.infer<typeof overviewSchema>['brokers'][number];

const groupOffsetSchema = z.object({
  topic: z.string(),
  partition: z.number(),
  committed: z.number(),
  start: z.number(),
  end: z.number(),
  lag: z.number(),
  member: z.string().optional(),
  error: z.string().optional(),
});
export type GroupOffset = z.infer<typeof groupOffsetSchema>;

export const groupSchema = z.object({
  name: z.string(),
  state: z.string(),
  protocolType: z.string(),
  protocol: z.string(),
  coordinator: z.number(),
  members: list(
    z.object({
      id: z.string(),
      instanceId: z.string().optional(),
      clientId: z.string(),
      host: z.string(),
      assigned: z
        .record(z.string(), z.array(z.number()))
        .nullish()
        .transform((value) => value ?? {}),
    })
  ),
  topicLag: z
    .record(z.string(), z.number())
    .nullish()
    .transform((value) => value ?? {}),
  lag: z.number(),
  offsets: list(groupOffsetSchema),
  error: z.string().optional(),
});
export type Group = z.infer<typeof groupSchema>;
export const groupsSchema = z.object({ items: list(groupSchema) });

export const producedSchema = z.object({ partition: z.number(), offset: z.number(), timestamp: z.string() });

export const topicsSchema = z.object({ items: list(topicSchema) });

export const kafkaMessagesSchema = z.object({
  items: list(
    z.object({
      partition: z.number(),
      offset: z.number(),
      timestamp: z.string(),
      key: payloadSchema.nullish(),
      value: payloadSchema.nullish(),
      headers: list(z.object({ key: z.string(), value: payloadSchema, masked: z.boolean().optional() })),
      keySchema: schemaRefSchema.optional(),
      valueSchema: schemaRefSchema.optional(),
      keyFormat: formatRefSchema.optional(),
      valueFormat: formatRefSchema.optional(),
      masked: z.boolean().optional(),
    })
  ),
  scanned: z.number(),
  complete: z.boolean(),
  limit_reached: z.boolean().default(false),
});

export const checkQuerySchema = z.object({
  error: z.object({ position: z.number(), message: z.string() }).nullish(),
});

export const meSchema = z.object({
  authEnabled: z.boolean(),
  email: z.string().optional(),
  name: z.string().optional(),
  loginToken: z.boolean().default(false),
});

export const addonsSchema = z
  .object({
    items: list(
      z.object({
        name: z.string(),
        title: z.string(),
        clusters: z
          .array(z.string())
          .nullish()
          .transform((value) => value ?? []),
      })
    ),
  })
  .transform((body) => body.items);

export type Addon = z.infer<typeof addonsSchema>[number];

export type Topic = z.infer<typeof topicsSchema>['items'][number];
export type KafkaMessage = z.infer<typeof kafkaMessagesSchema>['items'][number];

const connectStateSchema = z.object({
  state: z.string().default('UNKNOWN'),
  worker_id: z.string().default(''),
  trace: z.string().optional(),
});

export const connectorSchema = z.object({
  name: z.string(),
  type: z.string().default(''),
  config: z.record(z.string(), z.string()).default({}),
  connector: connectStateSchema.default({ state: 'UNKNOWN', worker_id: '' }),
  tasks: list(connectStateSchema.extend({ id: z.number() })),
  topics: z.array(z.string()).default([]),
});
export type Connector = z.infer<typeof connectorSchema>;

export const connectClustersSchema = z
  .object({
    items: list(z.object({ name: z.string(), connectors: list(connectorSchema), error: z.string().optional() })),
  })
  .transform((body) => body.items);
export type ConnectCluster = z.infer<typeof connectClustersSchema>[number];

export const pluginsSchema = z
  .object({ items: list(z.object({ class: z.string(), type: z.string(), version: z.string().default('') })) })
  .transform((body) => body.items);

export const aclSchema = z.object({
  principal: z.string(),
  host: z.string(),
  resourceType: z.string(),
  resourceName: z.string(),
  pattern: z.string(),
  operation: z.string(),
  permission: z.string(),
});
export type Acl = z.infer<typeof aclSchema>;
export const aclsSchema = z.object({ enabled: z.boolean(), items: list(aclSchema) });

export const scramUserSchema = z.object({
  user: z.string(),
  mechanisms: list(z.object({ mechanism: z.string(), iterations: z.number() })),
});
export type ScramUser = z.infer<typeof scramUserSchema>;
export const scramUsersSchema = z.object({ items: list(scramUserSchema) }).transform((body) => body.items);

/** One part of a quota's entity: a name, or the default of its type. */
export const quotaEntitySchema = z.object({
  type: z.enum(['user', 'client-id', 'ip']),
  name: z.string().optional(),
  default: z.boolean().optional(),
});
export type QuotaEntity = z.infer<typeof quotaEntitySchema>;
export const quotaSchema = z.object({ entity: list(quotaEntitySchema), values: z.record(z.string(), z.number()) });
export type Quota = z.infer<typeof quotaSchema>;
export const quotasSchema = z.object({ items: list(quotaSchema) }).transform((body) => body.items);

const seriesSchema = z.object({ name: z.string(), values: z.array(z.number()) });
export type Series = z.infer<typeof seriesSchema>;

/** Sampled history: messages per second and consumer lag. */
export const metricsSchema = z.object({
  enabled: z.boolean(),
  intervalSeconds: z.number().optional(),
  times: z.array(z.number()),
  messagesPerSecond: z.array(z.number()),
  topics: z.array(seriesSchema),
  groups: z.array(seriesSchema),
  topicRates: z.record(z.string(), z.number()).default({}),
});
export type Metrics = z.infer<typeof metricsSchema>;

const ksqlSourceSchema = z.object({
  name: z.string(),
  topic: z.string(),
  keyFormat: z.string(),
  valueFormat: z.string(),
  isWindowed: z.boolean().default(false),
});
export type KsqlSource = z.infer<typeof ksqlSourceSchema>;

const ksqlQuerySchema = z.object({
  id: z.string(),
  queryString: z.string(),
  sinks: z.array(z.string()).nullable().default([]),
  state: z.string().default(''),
});
export type KsqlQuery = z.infer<typeof ksqlQuerySchema>;

/** Streams, tables and persistent queries of the ksqlDB server. */
export const ksqlOverviewSchema = z.object({
  streams: z.array(ksqlSourceSchema),
  tables: z.array(ksqlSourceSchema),
  queries: z.array(ksqlQuerySchema),
});

/** Rows of a SELECT; stopped tells which cap ended a push query. */
export const ksqlResultSchema = z.object({
  queryId: z.string().default(''),
  columns: z.array(z.string()),
  types: z.array(z.string()),
  rows: z.array(z.array(z.unknown())),
  complete: z.boolean(),
  stopped: z.enum(['rows', 'size', 'time']).optional(),
  masked: z.boolean().optional(),
});
export type KsqlResult = z.infer<typeof ksqlResultSchema>;

/** ksqlDB's answer to statements: one entry per statement. */
export const ksqlStatementsSchema = z.array(
  z
    .object({
      '@type': z.string(),
      statementText: z.string().optional(),
      commandStatus: z.object({ status: z.string(), message: z.string() }).partial().optional(),
    })
    .loose()
);
export type KsqlStatementAnswer = z.infer<typeof ksqlStatementsSchema>[number];
