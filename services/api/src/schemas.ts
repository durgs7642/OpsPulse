import { z } from 'zod';

export const ServiceNameSchema = z.enum([
  'auth',
  'payment',
  'order',
  'inventory',
]);
export const IncidentStatusSchema = z.enum([
  'open',
  'acknowledged',
  'resolved',
  'closed',
]);
export const SeveritySchema = z.enum(['low', 'medium', 'high', 'critical']);
const DateTimeSchema = z.string().datetime({ offset: true });

export const ServiceListQuerySchema = z.object({});
export const MetricQuerySchema = z
  .object({
    service: ServiceNameSchema.optional(),
    from: DateTimeSchema.optional(),
    to: DateTimeSchema.optional(),
  })
  .strict();
export const IncidentListQuerySchema = z
  .object({
    status: IncidentStatusSchema.optional(),
    severity: SeveritySchema.optional(),
    service: ServiceNameSchema.optional(),
    page: z.coerce.number().int().min(1).default(1),
    limit: z.coerce.number().int().min(1).max(100).default(20),
  })
  .strict();
export const IncidentIdParamsSchema = z
  .object({ id: z.string().uuid() })
  .strict();
export const PatchIncidentBodySchema = z
  .object({ status: z.enum(['acknowledged', 'resolved']) })
  .strict();

export const ErrorResponseSchema = z
  .object({
    error: z.string(),
    message: z.string(),
    details: z.array(z.string()).optional(),
  })
  .strict();
export const HealthResponseSchema = z
  .object({ status: z.literal('ok'), database: z.literal('ok') })
  .strict();
export const ServiceResponseSchema = z
  .object({
    name: ServiceNameSchema,
    status: z.enum(['up', 'unknown']),
    lastSeen: DateTimeSchema.nullable(),
    dependsOn: z.array(ServiceNameSchema),
  })
  .strict();
export const MetricBucketSchema = z
  .object({
    bucket: DateTimeSchema,
    service: ServiceNameSchema,
    samples: z.number().int().nonnegative(),
    cpu: z.number().nullable(),
    memory: z.number().nullable(),
    latencyMs: z.number().nullable(),
    errorRate: z.number().nullable(),
    anomalyMetrics: z.array(
      z.enum(['cpu', 'memory', 'latencyMs', 'errorRate']),
    ),
  })
  .strict();
export const IncidentListItemSchema = z
  .object({
    incidentId: z.string().uuid(),
    service: ServiceNameSchema,
    startTime: DateTimeSchema,
    endTime: DateTimeSchema,
    severity: SeveritySchema,
    status: IncidentStatusSchema,
    affectedServices: z.array(ServiceNameSchema),
    rcaStatus: z.enum(['pending', 'in_progress', 'done', 'failed']),
    summary: z.string().nullable(),
    rootCause: z.string().nullable(),
    confidence: z.number().nullable(),
  })
  .strict();
export const IncidentListResponseSchema = z
  .object({
    data: z.array(IncidentListItemSchema),
    page: z.number().int().positive(),
    limit: z.number().int().positive(),
    total: z.number().int().nonnegative(),
  })
  .strict();
export const IncidentDetailResponseSchema = IncidentListItemSchema.extend({
  context: z.unknown(),
  suggestedFix: z.string().nullable(),
  logs: z.array(
    z
      .object({
        time: DateTimeSchema,
        level: z.enum(['debug', 'info', 'warn', 'error']),
        message: z.string(),
        traceId: z.string().nullable(),
      })
      .strict(),
  ),
}).strict();
export const AcceptedResponseSchema = z
  .object({
    incidentId: z.string().uuid(),
    rcaStatus: z.literal('pending'),
    message: z.string(),
  })
  .strict();
export const WsEventSchema = z.discriminatedUnion('type', [
  z.object({ type: z.literal('metric'), data: z.unknown() }).strict(),
  z.object({ type: z.literal('incident'), data: z.unknown() }).strict(),
  z.object({ type: z.literal('connected'), at: DateTimeSchema }).strict(),
]);

export type IncidentListItem = z.infer<typeof IncidentListItemSchema>;
