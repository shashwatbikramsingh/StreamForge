/**
 * LiveEventFeed — Milestone 6B, 6C, 6D
 * Production-quality real-time event explorer and streaming observability console.
 * Consumes GET /api/v1/events (with fallback to /api/v1/events/recent).
 * Features:
 * - 5-second automatic HTTP polling with pause/resume toggle
 * - Race-condition and stale-request protection
 * - Event type filtering (all, ride.requested, accepted, started, completed, cancelled)
 * - Reverse chronological sorting (most recent first)
 * - Ingestion latency telemetry badges
 * - Kafka source partition and offset indicators
 * - Modal integration for deep payload inspection
 * - Preservation of last successful dataset during transient network errors
 * - Obsidian Noir luxury styling
 */
import React, { useState, useEffect, useCallback, useRef } from 'react'
import { motion } from 'framer-motion'
import {
  Activity,
  RefreshCw,
  Pause,
  Play,
  Layers,
  FileCode,
  MapPin,
  Clock,
  AlertTriangle,
  ChevronRight,
  Filter,
  CheckCircle2,
} from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { RecentEventRecord } from '../../api/types'
import { EventDetailModal } from './EventDetailModal'

const LIMIT_OPTIONS = [10, 20, 50, 100]

export type EventFilterType =
  | 'all'
  | 'ride.requested'
  | 'ride.accepted'
  | 'ride.started'
  | 'ride.completed'
  | 'ride.cancelled'

interface FilterOption {
  id: EventFilterType
  label: string
  backendType?: string
}

const FILTER_OPTIONS: FilterOption[] = [
  { id: 'all', label: 'All Events' },
  { id: 'ride.requested', label: 'Requested', backendType: 'ride.requested' },
  { id: 'ride.accepted', label: 'Accepted', backendType: 'ride.accepted' },
  { id: 'ride.started', label: 'Started', backendType: 'ride.started' },
  { id: 'ride.completed', label: 'Completed', backendType: 'ride.completed' },
  { id: 'ride.cancelled', label: 'Cancelled', backendType: 'ride.cancelled' },
]

/**
 * Return badge styles for event types
 */
function getEventTypeBadge(type: string): { label: string; className: string } {
  switch (type) {
    case 'ride.requested':
      return {
        label: 'ride.requested',
        className: 'bg-sky-500/10 text-sky-400 border-sky-500/20',
      }
    case 'ride.accepted':
      return {
        label: 'ride.accepted',
        className: 'bg-indigo-500/10 text-indigo-400 border-indigo-500/20',
      }
    case 'ride.started':
      return {
        label: 'ride.started',
        className: 'bg-amber-500/10 text-amber-400 border-amber-500/20',
      }
    case 'ride.completed':
      return {
        label: 'ride.completed',
        className: 'bg-emerald-500/10 text-emerald-400 border-emerald-500/20',
      }
    case 'ride.cancelled':
      return {
        label: 'ride.cancelled',
        className: 'bg-rose-500/10 text-rose-400 border-rose-500/20',
      }
    default:
      return {
        label: type || 'unknown',
        className: 'bg-zinc-500/10 text-zinc-300 border-zinc-500/20',
      }
  }
}

/**
 * Format timestamp into readable UTC string
 */
function formatUtcTimestamp(isoStr: string): string {
  try {
    const d = new Date(isoStr)
    if (isNaN(d.getTime())) return isoStr
    return d.toISOString().replace('T', ' ').substring(0, 19) + ' UTC'
  } catch {
    return isoStr
  }
}

export const LiveEventFeed: React.FC = () => {
  const [events, setEvents] = useState<RecentEventRecord[] | null>(null)
  const [limit, setLimit] = useState<number>(20)
  const [activeFilter, setActiveFilter] = useState<EventFilterType>('all')
  const [isPolling, setIsPolling] = useState<boolean>(true)
  const [loading, setLoading] = useState<boolean>(true)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)
  const [lastRefreshed, setLastRefreshed] = useState<Date | null>(null)
  const [selectedEvent, setSelectedEvent] = useState<RecentEventRecord | null>(null)

  // Tracking refs for race conditions and in-flight request deduplication
  const requestIdRef = useRef<number>(0)
  const isFetchingRef = useRef<boolean>(false)

  const fetchEvents = useCallback(
    async (targetLimit: number, filter: EventFilterType, isBackground = false) => {
      // Prevent overlapping concurrent requests
      if (isFetchingRef.current) return
      isFetchingRef.current = true

      const currentReqId = ++requestIdRef.current
      if (!isBackground) {
        setLoading(true)
      }

      try {
        const filterOpt = FILTER_OPTIONS.find((f) => f.id === filter)
        const eventTypeParam =
          filterOpt && filterOpt.backendType ? filterOpt.backendType : undefined

        const data = await apiClient.getRecentEvents(
          {
            limit: targetLimit,
            event_type: eventTypeParam,
          },
          { timeoutMs: 8000 },
        )

        // Drop response if a newer request was dispatched in the meantime
        if (currentReqId !== requestIdRef.current) return

        // Sort reverse chronological by occurred_at DESC
        const sorted = [...data].sort((a, b) => {
          const tA = new Date(a.occurred_at).getTime() || 0
          const tB = new Date(b.occurred_at).getTime() || 0
          return tB - tA
        })

        setEvents(sorted)
        setErrorMsg(null)
        setLastRefreshed(new Date())
      } catch (err: unknown) {
        if (currentReqId !== requestIdRef.current) return

        const msg =
          err instanceof ApiClientError
            ? err.message
            : err instanceof Error
            ? err.message
            : 'Failed to retrieve recent events'

        // If we already have events, keep them and surface a non-destructive warning
        setErrorMsg(msg)
      } finally {
        isFetchingRef.current = false
        if (currentReqId === requestIdRef.current) {
          setLoading(false)
        }
      }
    },
    [],
  )

  // Initial load or manual filter/limit trigger
  useEffect(() => {
    void fetchEvents(limit, activeFilter, false)
  }, [fetchEvents, limit, activeFilter])

  // Support direct inspection via URL hash (e.g. #dashboard/events/inspect)
  useEffect(() => {
    if (events && events.length > 0 && typeof window !== 'undefined') {
      if (window.location.hash.includes('inspect')) {
        setSelectedEvent(events[0])
      }
    }
  }, [events])

  // Polling effect (every 5 seconds)
  useEffect(() => {
    if (!isPolling) return

    // Avoid unnecessary polling if user is currently deep inspecting an event in the modal
    if (selectedEvent !== null) return

    const interval = setInterval(() => {
      void fetchEvents(limit, activeFilter, true)
    }, 5000)

    return () => clearInterval(interval)
  }, [fetchEvents, isPolling, limit, activeFilter, selectedEvent])

  const handleFilterChange = (newFilter: EventFilterType) => {
    if (newFilter === activeFilter) return
    setActiveFilter(newFilter)
  }

  return (
    <div className="space-y-4">
      {/* Detail Modal */}
      <EventDetailModal
        event={selectedEvent}
        isOpen={selectedEvent !== null}
        onClose={() => setSelectedEvent(null)}
      />

      {/* Main Container */}
      <div className="bg-[#0E0E12] rounded-2xl p-6 border border-white/[0.08] shadow-xl relative overflow-hidden">
        {/* Ambient Top Glow */}
        <div className="absolute top-0 right-0 w-96 h-48 bg-gradient-to-bl from-[#E7D7BE]/5 via-transparent to-transparent pointer-events-none -z-0" />

        {/* 1. Header Row */}
        <div className="flex flex-col lg:flex-row lg:items-center justify-between gap-4 pb-4 border-b border-white/[0.06] relative z-10">
          <div>
            <div className="flex items-center gap-2">
              <h3 className="text-base font-bold text-[#F5F3EF] tracking-tight">
                Live Streaming Event Explorer
              </h3>
              <span className="inline-flex items-center gap-1 text-[11px] font-mono px-2 py-0.5 rounded-full bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
                <span className="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse" />
                <span>KRaft Partition Stream</span>
              </span>
            </div>
            <p className="text-xs text-[#A39E93] mt-0.5">
              Reverse-chronological immutable stream inspection from PostgreSQL{' '}
              <code className="text-[#E7D7BE]">processed_events</code>
            </p>
          </div>

          {/* Controls: Poll Toggle, Manual Refresh, Limit */}
          <div className="flex flex-wrap items-center gap-2 text-xs">
            {/* Auto-refresh Status & Toggle */}
            <button
              onClick={() => setIsPolling((prev) => !prev)}
              className={`flex items-center gap-1.5 px-3 py-1.5 rounded-xl font-mono text-xs font-semibold border transition-all ${
                isPolling
                  ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-400 hover:bg-emerald-500/20'
                  : 'bg-amber-500/10 border-amber-500/30 text-amber-400 hover:bg-amber-500/20'
              }`}
              title={isPolling ? 'Pause 5s auto-polling' : 'Resume 5s auto-polling'}
            >
              {isPolling ? (
                <>
                  <span className="w-2 h-2 rounded-full bg-emerald-400 animate-ping" />
                  <Pause className="w-3.5 h-3.5" />
                  <span>LIVE (5s)</span>
                </>
              ) : (
                <>
                  <Play className="w-3.5 h-3.5" />
                  <span>PAUSED</span>
                </>
              )}
            </button>

            {/* Manual Refresh Button */}
            <button
              onClick={() => void fetchEvents(limit, activeFilter, false)}
              disabled={loading}
              className="p-2 text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.05] rounded-xl border border-white/[0.08] transition-all disabled:opacity-50"
              title="Refresh events feed"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
            </button>

            {/* Limit Selector */}
            <div className="flex items-center gap-1 p-1 bg-white/[0.03] border border-white/[0.08] rounded-xl text-xs font-mono">
              <span className="text-[10px] text-[#71717A] px-1.5 uppercase hidden sm:inline">
                Limit
              </span>
              {LIMIT_OPTIONS.map((opt) => (
                <button
                  key={opt}
                  onClick={() => setLimit(opt)}
                  className={`px-2 py-0.5 rounded-lg text-xs font-semibold transition-all ${
                    limit === opt
                      ? 'bg-[#E7D7BE] text-[#08080A] shadow-md shadow-[#E7D7BE]/10'
                      : 'text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.04]'
                  }`}
                >
                  {opt}
                </button>
              ))}
            </div>

            {/* Last Refreshed Stamp */}
            {lastRefreshed && (
              <span className="text-[10px] font-mono text-[#71717A] hidden xl:inline">
                Synced {lastRefreshed.toLocaleTimeString([], { hour12: false })}
              </span>
            )}
          </div>
        </div>

        {/* 2. Filter Bar */}
        <div className="flex flex-col sm:flex-row items-start sm:items-center justify-between gap-3 py-3 relative z-10 border-b border-white/[0.04]">
          <div className="flex flex-wrap items-center gap-1.5">
            <span className="text-[10px] uppercase font-mono text-[#71717A] flex items-center gap-1 mr-1">
              <Filter className="w-3 h-3" />
              <span>Filter:</span>
            </span>
            {FILTER_OPTIONS.map((opt) => {
              const isActive = activeFilter === opt.id
              return (
                <button
                  key={opt.id}
                  onClick={() => handleFilterChange(opt.id)}
                  className={`px-2.5 py-1 rounded-lg text-xs font-mono transition-all border ${
                    isActive
                      ? 'bg-[#E7D7BE] text-[#08080A] border-[#E7D7BE] font-bold shadow-sm'
                      : 'bg-white/[0.02] text-[#A39E93] border-white/[0.06] hover:text-[#F5F3EF] hover:bg-white/[0.05]'
                  }`}
                >
                  {opt.label}
                </button>
              )
            })}
          </div>

          {/* Record Count Badge */}
          {events && (
            <div className="text-[11px] font-mono text-[#71717A] flex items-center gap-1.5 self-end sm:self-auto">
              <CheckCircle2 className="w-3 h-3 text-emerald-400" />
              <span>
                <strong className="text-[#F5F3EF]">{events.length}</strong>{' '}
                {events.length === 1 ? 'event' : 'events'} returned
              </span>
            </div>
          )}
        </div>

        {/* 3. Non-destructive Warning Toast if background refresh failed */}
        {errorMsg && events && events.length > 0 && (
          <div className="my-3 p-2.5 rounded-xl bg-amber-500/[0.08] border border-amber-500/20 flex items-center justify-between text-xs text-amber-200">
            <div className="flex items-center gap-2">
              <AlertTriangle className="w-4 h-4 text-amber-400 flex-shrink-0" />
              <span>
                Live polling warning: {errorMsg}. Preserving last successful dataset.
              </span>
            </div>
            <button
              onClick={() => void fetchEvents(limit, activeFilter, false)}
              className="px-2 py-0.5 rounded bg-amber-500/20 hover:bg-amber-500/30 text-amber-100 font-mono text-[10px] transition-all"
            >
              Retry Now
            </button>
          </div>
        )}

        {/* 4. Content Feed Area */}
        <div className="relative my-3 z-10 min-h-[300px]">
          {/* A. Initial Loading Skeleton */}
          {loading && !events && (
            <div className="space-y-2 py-2 animate-pulse">
              {[1, 2, 3, 4, 5, 6].map((i) => (
                <div
                  key={i}
                  className="h-14 rounded-xl bg-white/[0.02] border border-white/[0.05] flex items-center justify-between px-4 gap-4"
                >
                  <div className="flex items-center gap-3">
                    <div className="w-8 h-8 rounded bg-white/[0.05]" />
                    <div className="space-y-1.5">
                      <div className="h-3.5 w-32 bg-white/[0.05] rounded" />
                      <div className="h-2 w-24 bg-white/[0.03] rounded" />
                    </div>
                  </div>
                  <div className="w-20 h-5 bg-white/[0.05] rounded hidden sm:block" />
                  <div className="w-16 h-5 bg-white/[0.05] rounded" />
                </div>
              ))}
            </div>
          )}

          {/* B. Hard Error State (Initial load failed) */}
          {!loading && errorMsg && (!events || events.length === 0) && (
            <div className="w-full flex flex-col items-center justify-center text-center p-8 rounded-xl bg-rose-500/[0.03] border border-rose-500/20 my-4">
              <div className="w-10 h-10 rounded-xl bg-rose-500/10 border border-rose-500/20 flex items-center justify-center mb-3">
                <AlertTriangle className="w-5 h-5 text-rose-400" />
              </div>
              <h4 className="text-sm font-semibold text-[#F5F3EF]">Could not stream events</h4>
              <p className="text-xs text-rose-300/80 font-mono mt-1 max-w-md break-words">
                {errorMsg}
              </p>
              <button
                onClick={() => void fetchEvents(limit, activeFilter, false)}
                className="mt-4 px-4 py-1.5 text-xs font-semibold text-[#F5F3EF] bg-white/[0.05] hover:bg-white/[0.1] border border-white/15 rounded-lg transition-all flex items-center gap-1.5"
              >
                <RefreshCw className="w-3 h-3" />
                <span>Retry Stream</span>
              </button>
            </div>
          )}

          {/* C. Empty State */}
          {!loading && !errorMsg && events && events.length === 0 && (
            <div className="w-full flex flex-col items-center justify-center text-center p-12 rounded-xl bg-white/[0.01] border border-dashed border-white/10 my-4">
              <Activity className="w-10 h-10 text-white/20 mb-3" />
              <h4 className="text-sm font-semibold text-[#F5F3EF]">
                No matching events found
              </h4>
              <p className="text-xs text-[#A39E93] mt-1 max-w-sm">
                {activeFilter === 'all'
                  ? 'No streaming events have been ingested into PostgreSQL yet.'
                  : `No events matching filter "${activeFilter}" were found in recent records.`}
              </p>
              {activeFilter !== 'all' && (
                <button
                  onClick={() => setActiveFilter('all')}
                  className="mt-4 px-3 py-1 rounded-lg bg-white/[0.05] hover:bg-white/[0.1] text-xs font-mono text-[#E7D7BE] border border-white/10 transition-all"
                >
                  Clear Filter (Show All)
                </button>
              )}
            </div>
          )}

          {/* D. Live Event Rows */}
          {events && events.length > 0 && (
            <div className="space-y-1.5">
              {events.map((evt, idx) => {
                const badge = getEventTypeBadge(evt.event_type)
                const partitionLabel =
                  evt.source_partition != null
                    ? typeof evt.source_partition === 'number'
                      ? `P-0${evt.source_partition}`
                      : evt.source_partition
                    : evt.partition || null

                const pickupCity =
                  evt.pickup_city ||
                  (evt.payload?.pickup_city ? String(evt.payload.pickup_city) : null)
                const dropoffCity =
                  evt.dropoff_city ||
                  (evt.payload?.dropoff_city ? String(evt.payload.dropoff_city) : null)

                return (
                  <motion.div
                    key={`${evt.event_id}-${idx}`}
                    initial={{ opacity: 0, y: 4 }}
                    animate={{ opacity: 1, y: 0 }}
                    transition={{ duration: 0.2, delay: Math.min(idx * 0.02, 0.2) }}
                    onClick={() => setSelectedEvent(evt)}
                    className="group relative overflow-hidden rounded-xl p-3 bg-white/[0.015] hover:bg-white/[0.04] border border-white/[0.05] hover:border-white/20 transition-all cursor-pointer flex flex-col sm:flex-row items-start sm:items-center justify-between gap-3 text-xs"
                  >
                    {/* Left: Type Badge & Identifiers */}
                    <div className="flex items-center gap-3 min-w-0">
                      {/* Event Type Badge */}
                      <span
                        className={`inline-flex items-center px-2 py-0.5 rounded-md text-[11px] font-mono font-medium border flex-shrink-0 ${badge.className}`}
                      >
                        {badge.label}
                      </span>

                      {/* IDs */}
                      <div className="min-w-0 truncate">
                        <div className="flex items-center gap-2 truncate">
                          <span className="font-mono font-bold text-[#F5F3EF] truncate">
                            {evt.event_id}
                          </span>
                          <span className="text-[10px] font-mono text-[#71717A] hidden md:inline">
                            / {evt.ride_id}
                          </span>
                        </div>

                        {/* Optional corridor if present */}
                        {pickupCity && dropoffCity && (
                          <div className="flex items-center gap-1.5 text-[11px] text-[#A39E93] truncate mt-0.5">
                            <MapPin className="w-3 h-3 text-[#E7D7BE] flex-shrink-0" />
                            <span className="truncate">{pickupCity}</span>
                            <span className="text-[#71717A]">→</span>
                            <span className="truncate">{dropoffCity}</span>
                          </div>
                        )}
                      </div>
                    </div>

                    {/* Right: Kafka Partition, Latency, Timestamp & Action */}
                    <div className="flex items-center gap-3 sm:ml-auto flex-shrink-0 w-full sm:w-auto justify-between sm:justify-end font-mono text-[11px]">
                      {/* Kafka Partition & Offset */}
                      <div className="flex items-center gap-1.5 text-[#71717A] hidden lg:flex">
                        {partitionLabel && (
                          <span className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-white/[0.03] border border-white/[0.06] text-[#A39E93]">
                            <Layers className="w-3 h-3 text-[#EA580C]" />
                            <span>{partitionLabel}</span>
                          </span>
                        )}
                        {evt.source_offset != null && (
                          <span className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-white/[0.03] border border-white/[0.06] text-[#71717A]">
                            <FileCode className="w-3 h-3 text-sky-400" />
                            <span>#{evt.source_offset}</span>
                          </span>
                        )}
                      </div>

                      {/* Ingestion Latency Badge */}
                      {evt.ingestion_latency_ms != null ? (
                        <div
                          className={`inline-flex items-center gap-1 px-2 py-0.5 rounded-md text-[11px] font-semibold border ${
                            evt.ingestion_latency_ms < 15
                              ? 'bg-emerald-500/10 text-emerald-400 border-emerald-500/20'
                              : evt.ingestion_latency_ms < 50
                              ? 'bg-[#E7D7BE]/10 text-[#E7D7BE] border-[#E7D7BE]/20'
                              : 'bg-amber-500/10 text-amber-400 border-amber-500/20'
                          }`}
                          title={`Ingestion Latency: ${evt.ingestion_latency_ms.toFixed(2)} ms`}
                        >
                          <Activity className="w-3 h-3" />
                          <span>{evt.ingestion_latency_ms.toFixed(1)} ms</span>
                        </div>
                      ) : (
                        <span className="text-[#71717A] text-[10px] hidden sm:inline">
                          ~0 ms
                        </span>
                      )}

                      {/* Timestamp */}
                      <div className="flex items-center gap-1 text-[#A39E93]">
                        <Clock className="w-3 h-3 text-[#71717A]" />
                        <span title={formatUtcTimestamp(evt.occurred_at)}>
                          {evt.occurred_at
                            ? new Date(evt.occurred_at).toLocaleTimeString([], {
                                hour12: false,
                                hour: '2-digit',
                                minute: '2-digit',
                                second: '2-digit',
                              })
                            : 'N/A'}
                        </span>
                      </div>

                      {/* Click Chevron */}
                      <ChevronRight className="w-4 h-4 text-white/30 group-hover:text-[#E7D7BE] group-hover:translate-x-0.5 transition-all" />
                    </div>
                  </motion.div>
                )
              })}
            </div>
          )}
        </div>

        {/* 5. Footer Row */}
        <div className="pt-3 border-t border-white/[0.05] flex flex-col sm:flex-row items-start sm:items-center justify-between gap-2 text-[10px] font-mono text-[#71717A] relative z-10">
          <span>Sort: Reverse chronological (occurred_at DESC)</span>
          <span>Source: Kafka KRaft partition logs via PostgreSQL audit table</span>
        </div>
      </div>
    </div>
  )
}