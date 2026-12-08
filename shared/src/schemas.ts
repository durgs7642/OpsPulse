import { z } from 'zod';

const ServiceSchema = z.enum(['auth', 'payment', 'order', 'inventory']);
const IsoTimestampSchema = z.string().datetime({ offset: true });

export const MetricEventSchema = z
  .object({
    eventId: z.string().uuid(),
    time: IsoTimestampSchema,
    service: ServiceSchema,
    cpu: z.number().min(0).max(100),
    memory: z.number().min(0).max(100),
    latencyMs: z.number().min(0),
    errorRate: z.number().min(0).max(1),
  })
  .strict();

export const LogEventSchema = z
  .object({
    eventId: z.string().uuid(),
    time: IsoTimestampSchema,
    service: ServiceSchema,
    level: z.enum(['debug', 'info', 'warn', 'error']),
    message: z.string().min(1),
    traceId: z.string().min(1).optional(),
  })
  .strict();

export const AnomalyEventSchema = z
  .object({
    schemaVersion: z.literal(1),
    anomalyId: z.string().uuid(),
    detectedAt: IsoTimestampSchema,
    service: ServiceSchema,
    metric: z.enum(['cpu', 'memory', 'latencyMs', 'errorRate']),
    observedAt: IsoTimestampSchema,
    value: z.number(),
    score: z.number(),
    method: z.enum(['z-score', 'isolation-forest', 'ensemble']),
  })
  .strict();

export const IncidentSchema = z
  .object({
    schemaVersion: z.literal(1),
    incidentId: z.string().uuid(),
    occurredAt: IsoTimestampSchema,
    services: z.array(ServiceSchema).min(1),
    severity: z.enum(['low', 'medium', 'high', 'critical']),
    anomalyIds: z.array(z.string().uuid()).min(1),
    summary: z.string().min(1).optional(),
  })
  .strict();

export type MetricEvent = z.infer<typeof MetricEventSchema>;
export type LogEvent = z.infer<typeof LogEventSchema>;
export type AnomalyEvent = z.infer<typeof AnomalyEventSchema>;
export type Incident = z.infer<typeof IncidentSchema>;
