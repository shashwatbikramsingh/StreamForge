/**
 * StreamForge Analytics API Client
 * Production typed HTTP client communicating with FastAPI backend
 * Specification: streamforge_docs/api.md and RULES.md
 */

import type {
  EventsOverTime,
  EventsOverTimeParams,
  HealthStatus,
  MetricsOverview,
  MetricsOverviewParams,
  PipelineStats,
  ReadinessStatus,
  RecentEventRecord,
  RecentEventsParams,
  RideStatusCount,
  RideStatusParams,
  SessionStatus,
  TopRoute,
  TopRoutesParams,
} from './types'

export class ApiClientError extends Error {
  public statusCode: number
  public errorDetail: unknown
  public isNetworkError: boolean
  public correlationId?: string

  constructor(
    message: string,
    statusCode = 500,
    errorDetail?: unknown,
    isNetworkError = false,
    correlationId?: string,
  ) {
    super(message)
    this.name = 'ApiClientError'
    this.statusCode = statusCode
    this.errorDetail = errorDetail
    this.isNetworkError = isNetworkError
    this.correlationId = correlationId
  }
}

function generateCorrelationId(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `sf-${crypto.randomUUID().replace(/-/g, '')}`
  }
  return `sf-${Date.now().toString(16)}${Math.random().toString(16).slice(2, 14)}`
}

export interface RequestOptions {
  timeoutMs?: number
  signal?: AbortSignal
  headers?: Record<string, string>
  method?: 'GET' | 'POST'
  body?: unknown
}

export class StreamForgeApiClient {
  private readonly baseUrl: string
  private readonly defaultTimeoutMs: number

  constructor(baseUrl?: string, defaultTimeoutMs = 8000) {
    // Resolve base URL from environment variable or default to local API port
    const envUrl = typeof import.meta !== 'undefined' && import.meta.env ? import.meta.env.VITE_API_BASE_URL : undefined
    this.baseUrl = (baseUrl || envUrl || 'http://localhost:8000').replace(/\/+$/, '')
    this.defaultTimeoutMs = defaultTimeoutMs
  }

  public getBaseUrl(): string {
    return this.baseUrl
  }

  /**
   * Core reusable typed request method with timeout, network error, and JSON parsing handling.
   */
  public async request<T>(path: string, options: RequestOptions = {}): Promise<T> {
    const url = `${this.baseUrl}${path.startsWith('/') ? path : `/${path}`}`
    const timeoutMs = options.timeoutMs ?? this.defaultTimeoutMs

    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)

    // Handle external abort signal if provided
    if (options.signal) {
      options.signal.addEventListener('abort', () => controller.abort())
    }

    const correlationId = generateCorrelationId()
    try {
      const method = options.method ?? 'GET'
      const headers: Record<string, string> = {
        Accept: 'application/json',
        'X-Correlation-ID': correlationId,
        ...(method !== 'GET' ? { 'X-Requested-With': 'StreamForgeUI' } : {}),
        ...options.headers,
      }
      if (options.body !== undefined) {
        headers['Content-Type'] = 'application/json'
      }

      const response = await fetch(url, {
        method,
        headers,
        body: options.body !== undefined ? JSON.stringify(options.body) : undefined,
        credentials: 'include',
        signal: controller.signal,
      })

      clearTimeout(timer)
      const responseCorrId = response.headers.get('x-correlation-id') || correlationId

      // Handle non-2xx HTTP responses
      if (!response.ok) {
        let errorData: unknown = null
        try {
          errorData = await response.json()
        } catch {
          errorData = await response.text()
        }

        const message =
          errorData && typeof errorData === 'object' && 'detail' in errorData
            ? String((errorData as { detail: unknown }).detail)
            : `API request failed with status ${response.status} (${response.statusText})`

        throw new ApiClientError(message, response.status, errorData, false, responseCorrId)
      }

      // Parse JSON response
      const data: unknown = await response.json()
      return data as T
    } catch (err: unknown) {
      clearTimeout(timer)

      if (err instanceof ApiClientError) {
        throw err
      }

      if (err instanceof DOMException && err.name === 'AbortError') {
        throw new ApiClientError(
          `API request timed out after ${timeoutMs}ms`,
          408,
          null,
          true,
          correlationId,
        )
      }

      const errorMessage = err instanceof Error ? err.message : 'Unknown network failure'
      throw new ApiClientError(`Network connection error: ${errorMessage}`, 0, err, true, correlationId)
    }
  }

  // ---------------------------------------------------------------------------
  // 1. Health & Orchestration Probes
  // ---------------------------------------------------------------------------

  /**
   * Probe readiness of dependencies (PostgreSQL ping).
   * GET /health/ready
   */
  public async getReadiness(options?: RequestOptions): Promise<ReadinessStatus> {
    return this.request<ReadinessStatus>('/health/ready', options)
  }

  /**
   * Probe process liveness.
   * GET /health/live
   */
  public async getLiveness(options?: RequestOptions): Promise<HealthStatus> {
    return this.request<HealthStatus>('/health/live', options)
  }

  // ---------------------------------------------------------------------------
  // 1b. Authentication Session (HttpOnly cookie; no permanent secrets in bundle)
  // ---------------------------------------------------------------------------

  public async getSessionStatus(options?: RequestOptions): Promise<SessionStatus> {
    return this.request<SessionStatus>('/api/v1/auth/session', options)
  }

  public async login(
    username: string,
    password: string,
    options?: RequestOptions,
  ): Promise<SessionStatus> {
    return this.request<SessionStatus>('/api/v1/auth/login', {
      ...options,
      method: 'POST',
      body: { username, password },
    })
  }

  public async logout(options?: RequestOptions): Promise<SessionStatus> {
    return this.request<SessionStatus>('/api/v1/auth/logout', {
      ...options,
      method: 'POST',
    })
  }

  // ---------------------------------------------------------------------------
  // 2. Analytics & Operational Endpoints
  // ---------------------------------------------------------------------------

  /**
   * Platform high-level overview metrics (volume, completion rate, revenue).
   * GET /api/v1/metrics/overview
   */
  public async getMetricsOverview(
    params: MetricsOverviewParams = {},
    options?: RequestOptions,
  ): Promise<MetricsOverview> {
    const searchParams = new URLSearchParams()
    if (params.from) searchParams.set('from', params.from)
    if (params.to) searchParams.set('to', params.to)
    if (params.time_basis) searchParams.set('time_basis', params.time_basis)

    const query = searchParams.toString()
    const path = `/api/v1/metrics/overview${query ? `?${query}` : ''}`
    return this.request<MetricsOverview>(path, options)
  }

  /**
   * Time-series event bucketing by interval.
   * GET /api/v1/metrics/events-over-time
   */
  public async getEventsOverTime(
    params: EventsOverTimeParams = {},
    options?: RequestOptions,
  ): Promise<EventsOverTime> {
    const searchParams = new URLSearchParams()
    if (params.from) searchParams.set('from', params.from)
    if (params.to) searchParams.set('to', params.to)
    if (params.interval) searchParams.set('interval', params.interval)
    if (params.event_type) searchParams.set('event_type', params.event_type)

    const query = searchParams.toString()
    const path = `/api/v1/metrics/events-over-time${query ? `?${query}` : ''}`
    return this.request<EventsOverTime>(path, options)
  }

  /**
   * Distribution of rides by current lifecycle status.
   * GET /api/v1/metrics/ride-status
   */
  public async getRideStatus(
    params: RideStatusParams = {},
    options?: RequestOptions,
  ): Promise<RideStatusCount[]> {
    const searchParams = new URLSearchParams()
    if (params.from) searchParams.set('from', params.from)
    if (params.to) searchParams.set('to', params.to)

    const query = searchParams.toString()
    const path = `/api/v1/metrics/ride-status${query ? `?${query}` : ''}`
    return this.request<RideStatusCount[]>(path, options)
  }

  /**
   * Ranking of most frequented geographic routes.
   * GET /api/v1/metrics/top-routes
   */
  public async getTopRoutes(
    params: TopRoutesParams = {},
    options?: RequestOptions,
  ): Promise<TopRoute[]> {
    const searchParams = new URLSearchParams()
    if (params.from) searchParams.set('from', params.from)
    if (params.to) searchParams.set('to', params.to)
    if (params.limit !== undefined) searchParams.set('limit', String(params.limit))

    const query = searchParams.toString()
    const path = `/api/v1/metrics/top-routes${query ? `?${query}` : ''}`
    return this.request<TopRoute[]>(path, options)
  }

  /**
   * Operational pipeline statistics (duplicates, retries, DLQ count, latencies).
   * GET /api/v1/metrics/pipeline (with fallback to /api/v1/metrics/overview on prototype backend)
   */
  public async getPipelineStats(options?: RequestOptions): Promise<PipelineStats> {
    try {
      return await this.request<PipelineStats>('/api/v1/metrics/pipeline', options)
    } catch (err: unknown) {
      // If 404 on prototype container, extract pipeline stats from /api/v1/metrics/overview
      if (err instanceof ApiClientError && err.statusCode === 404) {
        try {
          const overview = await this.request<Record<string, unknown>>('/api/v1/metrics/overview', options)
          return {
            duplicates_ignored: Number(overview.duplicate_events ?? overview.duplicates_ignored) || 0,
            transient_retries: 0,
            total_dlq_events: Number(overview.failed_events ?? overview.total_dlq_events) || 0,
            avg_ingestion_latency_ms: null,
            p95_ingestion_latency_ms:
              typeof overview.p95_ingestion_latency_ms === 'number'
                ? overview.p95_ingestion_latency_ms
                : null,
          }
        } catch {
          // If fallback fails, rethrow original error
          throw err
        }
      }
      throw err
    }
  }

  /**
   * Adapter for normalizing recent event records between native and prototype schemas.
   * Preserves factual fields without manufacturing missing data.
   */
  private adaptRecentEvent(raw: Record<string, unknown>): RecentEventRecord {
    const ingestion_latency_ms =
      typeof raw.ingestion_latency_ms === 'number'
        ? raw.ingestion_latency_ms
        : typeof raw.latency_ms === 'number'
        ? raw.latency_ms
        : null

    const source_partition =
      raw.source_partition !== undefined && raw.source_partition !== null
        ? (raw.source_partition as number)
        : raw.partition !== undefined && raw.partition !== null
        ? (raw.partition as string | number)
        : null

    const source_offset =
      typeof raw.source_offset === 'number' ? raw.source_offset : null

    return {
      event_id: String(raw.event_id || ''),
      ride_id: String(raw.ride_id || ''),
      event_type: String(raw.event_type || ''),
      occurred_at: String(raw.occurred_at || ''),
      produced_at: raw.produced_at ? String(raw.produced_at) : null,
      ingested_at: raw.ingested_at ? String(raw.ingested_at) : null,
      ingestion_latency_ms,
      source_partition,
      source_offset,
      payload:
        raw.payload && typeof raw.payload === 'object'
          ? (raw.payload as Record<string, unknown>)
          : {},
      pickup_city: typeof raw.pickup_city === 'string' ? raw.pickup_city : undefined,
      dropoff_city: typeof raw.dropoff_city === 'string' ? raw.dropoff_city : undefined,
      fare_amount: typeof raw.fare_amount === 'number' ? raw.fare_amount : undefined,
      status: typeof raw.status === 'string' ? raw.status : undefined,
      latency_ms: typeof raw.latency_ms === 'number' ? raw.latency_ms : undefined,
      partition: typeof raw.partition === 'string' ? raw.partition : undefined,
      dedup_hash: typeof raw.dedup_hash === 'string' ? raw.dedup_hash : undefined,
    }
  }

  /**
   * Recent processed streaming events.
   * GET /api/v1/events (with fallback to /api/v1/events/recent)
   */
  public async getRecentEvents(
    params: RecentEventsParams = {},
    options?: RequestOptions,
  ): Promise<RecentEventRecord[]> {
    const searchParams = new URLSearchParams()
    if (params.limit !== undefined) searchParams.set('limit', String(params.limit))
    if (params.event_type && params.event_type !== 'all') {
      searchParams.set('event_type', params.event_type)
    }

    const query = searchParams.toString()
    const primaryPath = `/api/v1/events${query ? `?${query}` : ''}`

    try {
      const data = await this.request<Record<string, unknown>[]>(primaryPath, options)
      return Array.isArray(data) ? data.map((d) => this.adaptRecentEvent(d)) : []
    } catch (err: unknown) {
      // If 404, fallback to backward-compatibility alias /api/v1/events/recent
      if (err instanceof ApiClientError && err.statusCode === 404) {
        const fallbackPath = `/api/v1/events/recent${query ? `?${query}` : ''}`
        const fallbackData = await this.request<Record<string, unknown>[]>(fallbackPath, options)
        let adapted = Array.isArray(fallbackData) ? fallbackData.map((d) => this.adaptRecentEvent(d)) : []
        if (params.event_type && params.event_type !== 'all') {
          adapted = adapted.filter((e) => e.event_type === params.event_type)
        }
        return adapted
      }
      throw err
    }
  }
}

// Export singleton instance for seamless consumption across components
export const apiClient = new StreamForgeApiClient()
