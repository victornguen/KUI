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

export const clustersSchema = z.object({
  items: list(z.object({ name: z.string(), readOnly: z.boolean().default(false) })),
});

export const producedSchema = z.object({ partition: z.number(), offset: z.number(), timestamp: z.string() });

export const topicsSchema = z.object({
  items: list(
    z.object({
      name: z.string(),
      internal: z.boolean(),
      partitions: list(z.object({ id: z.number(), low: z.number(), high: z.number() })),
    })
  ),
});

export const kafkaMessagesSchema = z.object({
  items: list(
    z.object({
      partition: z.number(),
      offset: z.number(),
      timestamp: z.string(),
      key: payloadSchema.nullish(),
      value: payloadSchema.nullish(),
      headers: list(z.object({ key: z.string(), value: payloadSchema })),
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
});

export type Topic = z.infer<typeof topicsSchema>['items'][number];
export type KafkaMessage = z.infer<typeof kafkaMessagesSchema>['items'][number];
