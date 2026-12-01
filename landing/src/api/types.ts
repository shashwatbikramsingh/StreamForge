/**
 * StreamForge Analytics API — TypeScript Schema Definitions
 * Conforms strictly to streamforge_docs/api.md and src/streamforge/api/schemas/
 */

export interface HealthStatus {
  status: string
  service: string
  timestamp: string
  database_connected?: boolean
}

export interface ReadinessStatus {
  status: 'ready' | 'degraded' | string
  service?: string
  database?: 'connected' | 'disconnected' | string
  database_connected?: boolean
  timestamp?: string
  detail?: string | null
}

export interface TimeRange {
  from_time: string | null
  to_time: string | null
  time_basis: 'event_time' | 'ingested_at' | string
}

export interface MetricsOverview {
  generated_at: string
  // Prototype backend shape
  time_basis?: string
  // Day 10 native shape
  time_range?: TimeRange
  currency: string
  total_events: number
  completed_rides: number
  cancelled_terminal_rides: number
  // Prototype backend
  cancellation_rate: number | null
  total_completed_fare_inr?: number
  active_drivers?: number
  success_rate_percent?: number
  failed_events_percent?: number
  failed_events?: number
  duplicate_events?: number
  processing_rate_per_sec?: number
  p95_ingestion_latency_ms?: number
  data_source?: string
  // Day 10 native shape
  eligible_terminal_rides?: number
  active_rides?: number
  completed_fare_total?: string | number
}

export interface TimeBucketPoint {
  bucket: string
  count: number
  event_type?: string | null
}

export interface EventsOverTime {
  time_range: TimeRange
  interval: 'minute' | 'hour' | 'day' | string
  buckets: TimeBucketPoint[]
}

export interface RideStatusCount {
  status: string
  count: number
}

export interface TopRoute {
  pickup_city: string
  dropoff_city: string
  ride_count: number
}

export interface RecentEventRecord {
  event_id: string
  ride_id: string
  event_type: string
  occurred_at: string
  produced_at?: string | null
  ingested_at?: string | null
  ingestion_latency_ms: number | null
  source_partition?: number | string | null
  source_offset?: number | null
  payload?: Record<string, unknown>
  // Prototype compatibility attributes
  pickup_city?: string
  dropoff_city?: string
  fare_amount?: number
  status?: string
  latency_ms?: number
  partition?: string
  dedup_hash?: string
}

export interface PipelineStats {
  duplicates_ignored: number
  transient_retries: number
  total_dlq_events: number
  avg_ingestion_latency_ms: number | null
  p95_ingestion_latency_ms: number | null
}

export interface ApiError {
  error: string
  detail: string | Record<string, unknown> | Array<unknown>
  status_code: number
  timestamp?: string
}

// Query Parameter Interfaces
export interface MetricsOverviewParams {
  from?: string
  to?: string
  time_basis?: 'event_time' | 'ingested_at'
}

export interface EventsOverTimeParams {
  from?: string
  to?: string
  interval?: 'minute' | 'hour' | 'day'
  event_type?: string
}

export interface RideStatusParams {
  from?: string
  to?: string
}

export interface TopRoutesParams {
  from?: string
  to?: string
  limit?: number
}

export interface RecentEventsParams {
  limit?: number
  event_type?: string
}

export interface SessionStatus {
  auth_enabled: boolean
  authenticated: boolean
  subject?: string | null
  role?: string | null
  scopes: string[]
}
