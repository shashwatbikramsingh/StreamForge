/**
 * RideStatusChart — Milestone 4B
 * Native SVG Donut Chart displaying ride lifecycle status distribution.
 * Consumes GET /api/v1/metrics/ride-status.
 * Obsidian Noir & Champagne Gold luxury analytics styling.
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react'
import { motion, AnimatePresence } from 'framer-motion'
import { Layers, AlertTriangle, RefreshCw, Car } from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { RideStatusCount } from '../../api/types'

// Lifecycle status semantic color and label mapping
interface StatusConfig {
  label: string
  color: string
  badgeBg: string
  badgeBorder: string
}

const STATUS_CONFIG: Record<string, StatusConfig> = {
  'ride.completed': {
    label: 'Completed',
    color: '#10B981', // Emerald
    badgeBg: 'rgba(16, 185, 129, 0.1)',
    badgeBorder: 'rgba(16, 185, 129, 0.25)',
  },
  'ride.requested': {
    label: 'Requested',
    color: '#E7D7BE', // Champagne Gold
    badgeBg: 'rgba(231, 215, 190, 0.1)',
    badgeBorder: 'rgba(231, 215, 190, 0.25)',
  },
  'ride.started': {
    label: 'In Progress',
    color: '#3B82F6', // Blue
    badgeBg: 'rgba(59, 130, 246, 0.1)',
    badgeBorder: 'rgba(59, 130, 246, 0.25)',
  },
  'ride.accepted': {
    label: 'Accepted',
    color: '#EA580C', // Warm Ember
    badgeBg: 'rgba(234, 88, 12, 0.1)',
    badgeBorder: 'rgba(234, 88, 12, 0.25)',
  },
  'ride.cancelled': {
    label: 'Cancelled',
    color: '#EF4444', // Rose
    badgeBg: 'rgba(239, 68, 68, 0.1)',
    badgeBorder: 'rgba(239, 68, 68, 0.25)',
  },
}

const DEFAULT_CONFIG: StatusConfig = {
  label: 'Unknown',
  color: '#8B5CF6', // Purple
  badgeBg: 'rgba(139, 92, 246, 0.1)',
  badgeBorder: 'rgba(139, 92, 246, 0.25)',
}

function getStatusMeta(status: string): StatusConfig {
  const normalized = status.toLowerCase().trim()
  if (STATUS_CONFIG[normalized]) return STATUS_CONFIG[normalized]

  // Fallback heuristic for generic names like "completed", "cancelled", etc.
  for (const [k, v] of Object.entries(STATUS_CONFIG)) {
    if (normalized.includes(k.replace('ride.', ''))) return v
  }

  // Format capitalized unknown status
  const formatted = status.replace(/^ride\./i, '').replace(/_/g, ' ')
  return {
    ...DEFAULT_CONFIG,
    label: formatted.charAt(0).toUpperCase() + formatted.slice(1),
  }
}

function fmtCompact(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`
  return String(n)
}

export const RideStatusChart: React.FC = () => {
  const [data, setData] = useState<RideStatusCount[] | null>(null)
  const [loading, setLoading] = useState<boolean>(true)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)
  const [hoveredStatus, setHoveredStatus] = useState<string | null>(null)

  const fetchRideStatus = useCallback(async () => {
    setLoading(true)
    setErrorMsg(null)

    try {
      const res = await apiClient.getRideStatus({}, { timeoutMs: 8000 })
      setData(res)
      setErrorMsg(null)
    } catch (err: unknown) {
      setData(null)
      const msg =
        err instanceof ApiClientError
          ? err.message
          : err instanceof Error
          ? err.message
          : 'Failed to fetch ride status distribution'
      setErrorMsg(msg)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void fetchRideStatus()
  }, [fetchRideStatus])

  // Total rides across all returned statuses
  const totalRides = useMemo(() => {
    if (!data || !Array.isArray(data)) return 0
    return data.reduce((sum, item) => sum + (Number(item.count) || 0), 0)
  }, [data])

  // Clean, sorted slices with metadata, percentages, and arc metrics
  const slices = useMemo(() => {
    if (!data || !Array.isArray(data) || totalRides === 0) return []

    // Sort: completed first, requested second, started third, cancelled fourth
    const rank: Record<string, number> = {
      'ride.completed': 1,
      'ride.requested': 2,
      'ride.started': 3,
      'ride.accepted': 4,
      'ride.cancelled': 5,
    }

    const sorted = [...data].sort((a, b) => {
      const rA = rank[a.status] || 99
      const rB = rank[b.status] || 99
      if (rA !== rB) return rA - rB
      return b.count - a.count
    })

    const RADIUS = 75
    const CIRCUMFERENCE = 2 * Math.PI * RADIUS

    let cumulativePct = 0
    return sorted.map((item) => {
      const count = Number(item.count) || 0
      const pct = count / totalRides
      const strokeLength = pct * CIRCUMFERENCE
      const strokeOffset = -(cumulativePct * CIRCUMFERENCE)
      cumulativePct += pct

      return {
        status: item.status,
        count,
        pct: pct * 100,
        meta: getStatusMeta(item.status),
        strokeLength,
        strokeOffset,
      }
    })
  }, [data, totalRides])

  // Active slice details if hovered, otherwise total summary
  const activeDetail = useMemo(() => {
    if (hoveredStatus) {
      const found = slices.find((s) => s.status === hoveredStatus)
      if (found) {
        return {
          title: found.meta.label,
          value: fmtCompact(found.count),
          rawCount: found.count.toLocaleString(),
          pctStr: `${found.pct.toFixed(1)}%`,
          color: found.meta.color,
        }
      }
    }
    return {
      title: 'Total Rides',
      value: fmtCompact(totalRides),
      rawCount: totalRides.toLocaleString(),
      pctStr: '100%',
      color: '#F5F3EF',
    }
  }, [hoveredStatus, slices, totalRides])

  const RADIUS = 75
  const CIRCUMFERENCE = 2 * Math.PI * RADIUS

  return (
    <div className="bg-[#0E0E12] rounded-2xl p-6 border border-white/[0.08] shadow-xl flex flex-col justify-between h-full relative overflow-hidden group">
      {/* Subtle background glow */}
      <div className="absolute top-0 right-0 w-64 h-48 bg-gradient-to-bl from-emerald-500/5 via-transparent to-transparent pointer-events-none -z-0" />

      {/* Header Row */}
      <div className="flex items-center justify-between pb-4 border-b border-white/[0.06] relative z-10">
        <div>
          <div className="flex items-center gap-2">
            <h3 className="text-sm font-bold text-[#F5F3EF] tracking-tight">Ride Status Breakdown</h3>
            <span className="inline-flex items-center gap-1 text-[10px] font-mono px-2 py-0.5 rounded-full bg-emerald-500/10 text-emerald-400 border border-emerald-500/20">
              <Car className="w-3 h-3 text-emerald-400" />
              <span>Cohorts</span>
            </span>
          </div>
          <p className="text-xs text-[#A39E93] mt-0.5">
            Projection distribution in PostgreSQL <code className="text-[#E7D7BE]">rides</code>
          </p>
        </div>

        <button
          onClick={fetchRideStatus}
          disabled={loading}
          className="p-1.5 text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.05] rounded-lg transition-all disabled:opacity-50"
          title="Refresh ride status"
        >
          <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
        </button>
      </div>

      {/* Center Canvas Area */}
      <div className="relative my-4 flex flex-col items-center justify-center min-h-[220px] z-10">
        {/* 1. Loading Skeleton State */}
        {loading && (
          <div className="flex flex-col items-center justify-center space-y-3 animate-pulse">
            <div className="w-44 h-44 rounded-full border-8 border-white/[0.05] border-t-[#E7D7BE]/30 animate-spin" />
            <span className="text-xs font-mono text-[#71717A]">Calculating ride cohorts…</span>
          </div>
        )}

        {/* 2. Error State */}
        {!loading && errorMsg && (
          <div className="w-full flex flex-col items-center justify-center text-center p-6 rounded-xl bg-rose-500/[0.03] border border-rose-500/20">
            <div className="w-10 h-10 rounded-xl bg-rose-500/10 border border-rose-500/20 flex items-center justify-center mb-3">
              <AlertTriangle className="w-5 h-5 text-rose-400" />
            </div>
            <h4 className="text-sm font-semibold text-[#F5F3EF]">Could not load status distribution</h4>
            <p className="text-xs text-rose-300/80 font-mono mt-1 max-w-xs break-words">{errorMsg}</p>
            <button
              onClick={fetchRideStatus}
              className="mt-4 px-3.5 py-1.5 text-xs font-semibold text-[#F5F3EF] bg-white/[0.05] hover:bg-white/[0.1] border border-white/15 rounded-lg transition-all flex items-center gap-1.5"
            >
              <RefreshCw className="w-3 h-3" />
              <span>Retry Query</span>
            </button>
          </div>
        )}

        {/* 3. Empty Data State */}
        {!loading && !errorMsg && slices.length === 0 && (
          <div className="w-full flex flex-col items-center justify-center text-center p-6 rounded-xl bg-white/[0.01] border border-dashed border-white/10">
            <Layers className="w-8 h-8 text-white/20 mb-2" />
            <h4 className="text-sm font-semibold text-[#F5F3EF]">No ride records found</h4>
            <p className="text-xs text-[#A39E93] mt-1 max-w-xs">
              No rides are currently recorded in the projection store.
            </p>
          </div>
        )}

        {/* 4. Live Native SVG Donut Chart Canvas */}
        {!loading && !errorMsg && slices.length > 0 && (
          <div className="relative w-48 h-48 sm:w-52 sm:h-52 flex items-center justify-center">
            <svg
              viewBox="0 0 200 200"
              className="w-full h-full -rotate-90 transform select-none overflow-visible"
            >
              {/* Background Track Ring */}
              <circle
                cx="100"
                cy="100"
                r={RADIUS}
                fill="none"
                stroke="rgba(255, 255, 255, 0.04)"
                strokeWidth="24"
              />

              {/* Status Segment Rings */}
              {slices.map((slice) => {
                const isHovered = hoveredStatus === slice.status
                return (
                  <circle
                    key={slice.status}
                    cx="100"
                    cy="100"
                    r={RADIUS}
                    fill="none"
                    stroke={slice.meta.color}
                    strokeWidth={isHovered ? 28 : 24}
                    strokeDasharray={`${slice.strokeLength} ${CIRCUMFERENCE - slice.strokeLength}`}
                    strokeDashoffset={slice.strokeOffset}
                    strokeLinecap="round"
                    className="transition-all duration-300 cursor-pointer"
                    style={{
                      opacity: hoveredStatus && !isHovered ? 0.35 : 1,
                      filter: isHovered ? `drop-shadow(0 0 8px ${slice.meta.color})` : 'none',
                    }}
                    onMouseEnter={() => setHoveredStatus(slice.status)}
                    onMouseLeave={() => setHoveredStatus(null)}
                  />
                )
              })}
            </svg>

            {/* Donut Center Display */}
            <div className="absolute inset-0 flex flex-col items-center justify-center text-center pointer-events-none px-4">
              <AnimatePresence mode="wait">
                <motion.div
                  key={activeDetail.title}
                  initial={{ opacity: 0, scale: 0.9 }}
                  animate={{ opacity: 1, scale: 1 }}
                  exit={{ opacity: 0, scale: 0.9 }}
                  transition={{ duration: 0.15 }}
                  className="flex flex-col items-center"
                >
                  <span
                    className="text-2xl sm:text-3xl font-extrabold font-mono tracking-tight leading-none"
                    style={{ color: activeDetail.color }}
                  >
                    {activeDetail.value}
                  </span>
                  <span className="text-[11px] font-semibold text-[#A39E93] mt-1 truncate max-w-[120px]">
                    {activeDetail.title}
                  </span>
                  <span className="text-[10px] font-mono text-[#71717A] mt-0.5">
                    {activeDetail.pctStr}
                  </span>
                </motion.div>
              </AnimatePresence>
            </div>
          </div>
        )}
      </div>

      {/* Interactive Legend List */}
      {!loading && !errorMsg && slices.length > 0 && (
        <div className="space-y-1.5 pt-3 border-t border-white/[0.06] relative z-10">
          {slices.map((slice) => {
            const isHovered = hoveredStatus === slice.status
            return (
              <div
                key={slice.status}
                onMouseEnter={() => setHoveredStatus(slice.status)}
                onMouseLeave={() => setHoveredStatus(null)}
                className={`flex items-center justify-between px-3 py-1.5 rounded-xl text-xs font-mono transition-all cursor-pointer ${
                  isHovered
                    ? 'bg-white/[0.08] border border-white/15 scale-[1.02]'
                    : 'hover:bg-white/[0.03] border border-transparent'
                }`}
              >
                <div className="flex items-center gap-2 truncate">
                  <span
                    className="w-2.5 h-2.5 rounded-full flex-shrink-0 transition-transform"
                    style={{
                      backgroundColor: slice.meta.color,
                      transform: isHovered ? 'scale(1.25)' : 'scale(1)',
                      boxShadow: isHovered ? `0 0 8px ${slice.meta.color}` : 'none',
                    }}
                  />
                  <span className={`text-xs font-medium truncate ${isHovered ? 'text-white font-bold' : 'text-[#F5F3EF]'}`}>
                    {slice.meta.label}
                  </span>
                </div>

                <div className="flex items-center gap-3 flex-shrink-0 ml-2">
                  <span className="text-[#A39E93] text-[11px]">{slice.count.toLocaleString()}</span>
                  <span
                    className="text-[11px] font-bold px-1.5 py-0.5 rounded"
                    style={{
                      backgroundColor: slice.meta.badgeBg,
                      color: slice.meta.color,
                      border: `1px solid ${slice.meta.badgeBorder}`,
                    }}
                  >
                    {slice.pct.toFixed(1)}%
                  </span>
                </div>
              </div>
            )
          })}
        </div>
      )}

      {/* Footer Info */}
      <div className="pt-3 border-t border-white/[0.05] flex items-center justify-between text-[10px] font-mono text-[#71717A] relative z-10 mt-auto">
        <span>Lifecycle distribution</span>
        <span>Store: PostgreSQL</span>
      </div>
    </div>
  )
}
