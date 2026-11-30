/**
 * TopRoutesTable — Milestone 5A
 * Geographic Top Routes Leaderboard displaying Bengaluru corridors by ride volume.
 * Consumes GET /api/v1/metrics/top-routes with configurable limits (5, 10, 20).
 * Obsidian Noir & Champagne Gold luxury analytics styling.
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react'
import { motion } from 'framer-motion'
import {
  MapPin,
  ArrowRight,
  TrendingUp,
  AlertTriangle,
  RefreshCw,
  Navigation,
  Compass,
} from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { TopRoute } from '../../api/types'

interface TopRoutesTableProps {
  initialLimit?: number
  className?: string
}

const LIMIT_OPTIONS = [5, 10, 20]

export const TopRoutesTable: React.FC<TopRoutesTableProps> = ({
  initialLimit = 10,
  className = '',
}) => {
  const [routes, setRoutes] = useState<TopRoute[] | null>(null)
  const [limit, setLimit] = useState<number>(initialLimit)
  const [loading, setLoading] = useState<boolean>(true)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)
  const [hoveredIdx, setHoveredIdx] = useState<number | null>(null)

  const fetchRoutes = useCallback(async (lim: number) => {
    setLoading(true)
    setErrorMsg(null)

    try {
      const res = await apiClient.getTopRoutes({ limit: lim }, { timeoutMs: 8000 })
      setRoutes(res)
      setErrorMsg(null)
    } catch (err: unknown) {
      setRoutes(null)
      const msg =
        err instanceof ApiClientError
          ? err.message
          : err instanceof Error
          ? err.message
          : 'Failed to fetch top routes'
      setErrorMsg(msg)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void fetchRoutes(limit)
  }, [fetchRoutes, limit])

  // Calculation of highest ride count for proportional frequency bars
  const maxRideCount = useMemo(() => {
    if (!routes || routes.length === 0) return 1
    return Math.max(...routes.map((r) => r.ride_count), 1)
  }, [routes])

  // Aggregate ride count across returned top routes
  const totalTopRides = useMemo(() => {
    if (!routes) return 0
    return routes.reduce((sum, r) => sum + r.ride_count, 0)
  }, [routes])

  return (
    <div
      className={`bg-[#0E0E12] rounded-2xl p-6 border border-white/[0.08] shadow-xl relative overflow-hidden group ${className}`}
    >
      {/* Subtle background glow */}
      <div className="absolute top-0 right-0 w-80 h-48 bg-gradient-to-bl from-[#E7D7BE]/5 via-transparent to-transparent pointer-events-none -z-0" />

      {/* Header Row */}
      <div className="flex flex-col sm:flex-row items-start sm:items-center justify-between gap-4 pb-4 border-b border-white/[0.06] relative z-10">
        <div>
          <div className="flex items-center gap-2">
            <h3 className="text-sm font-bold text-[#F5F3EF] tracking-tight">
              Top Geographic Routes
            </h3>
            <span className="inline-flex items-center gap-1 text-[10px] font-mono px-2 py-0.5 rounded-full bg-[#E7D7BE]/10 text-[#E7D7BE] border border-[#E7D7BE]/20">
              <Compass className="w-3 h-3 text-[#E7D7BE]" />
              <span>Bengaluru Corridors</span>
            </span>
          </div>
          <p className="text-xs text-[#A39E93] mt-0.5">
            Most frequented origin-destination pairs ranked by demand density in PostgreSQL{' '}
            <code className="text-[#E7D7BE]">rides</code>
          </p>
        </div>

        {/* Limit Selector & Refresh */}
        <div className="flex items-center gap-2">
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

          <button
            onClick={() => fetchRoutes(limit)}
            disabled={loading}
            className="p-1.5 text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.05] rounded-xl border border-white/[0.08] transition-all disabled:opacity-50"
            title="Refresh top routes"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
          </button>
        </div>
      </div>

      {/* Summary Stat Banner */}
      {!loading && !errorMsg && routes && routes.length > 0 && (
        <div className="flex items-center gap-6 py-2.5 px-4 my-3 rounded-xl bg-white/[0.02] border border-white/[0.04] text-xs font-mono relative z-10">
          <div>
            <span className="text-[#71717A] text-[10px] uppercase block">Ranked Routes</span>
            <span className="text-[#F5F3EF] font-bold text-sm">{routes.length} pairs</span>
          </div>
          <div className="border-l border-white/[0.06] pl-6">
            <span className="text-[#71717A] text-[10px] uppercase block">Top Corridor Volume</span>
            <span className="text-[#E7D7BE] font-bold text-sm">
              {routes[0].ride_count.toLocaleString()} rides
            </span>
          </div>
          <div className="border-l border-white/[0.06] pl-6 hidden md:block">
            <span className="text-[#71717A] text-[10px] uppercase block">
              Top {routes.length} Volume
            </span>
            <span className="text-emerald-400 font-bold text-sm">
              {totalTopRides.toLocaleString()} rides
            </span>
          </div>
        </div>
      )}

      {/* Content Area */}
      <div className="relative my-2 z-10 min-h-[200px]">
        {/* 1. Loading Skeleton */}
        {loading && (
          <div className="space-y-3 animate-pulse py-2">
            {[1, 2, 3, 4, 5].map((i) => (
              <div
                key={i}
                className="h-14 rounded-xl bg-white/[0.02] border border-white/[0.05] flex items-center justify-between px-4 gap-4"
              >
                <div className="w-6 h-6 rounded bg-white/[0.05]" />
                <div className="flex-1 space-y-1.5">
                  <div className="h-3.5 w-48 bg-white/[0.05] rounded" />
                  <div className="h-2 w-32 bg-white/[0.03] rounded" />
                </div>
                <div className="w-16 h-4 bg-white/[0.05] rounded" />
              </div>
            ))}
          </div>
        )}

        {/* 2. Error State */}
        {!loading && errorMsg && (
          <div className="w-full flex flex-col items-center justify-center text-center p-8 rounded-xl bg-rose-500/[0.03] border border-rose-500/20 my-2">
            <div className="w-10 h-10 rounded-xl bg-rose-500/10 border border-rose-500/20 flex items-center justify-center mb-3">
              <AlertTriangle className="w-5 h-5 text-rose-400" />
            </div>
            <h4 className="text-sm font-semibold text-[#F5F3EF]">Could not load route rankings</h4>
            <p className="text-xs text-rose-300/80 font-mono mt-1 max-w-md break-words">{errorMsg}</p>
            <button
              onClick={() => fetchRoutes(limit)}
              className="mt-4 px-4 py-1.5 text-xs font-semibold text-[#F5F3EF] bg-white/[0.05] hover:bg-white/[0.1] border border-white/15 rounded-lg transition-all flex items-center gap-1.5"
            >
              <RefreshCw className="w-3 h-3" />
              <span>Retry Query</span>
            </button>
          </div>
        )}

        {/* 3. Empty State */}
        {!loading && !errorMsg && routes && routes.length === 0 && (
          <div className="w-full flex flex-col items-center justify-center text-center p-8 rounded-xl bg-white/[0.01] border border-dashed border-white/10 my-2">
            <Navigation className="w-8 h-8 text-white/20 mb-2" />
            <h4 className="text-sm font-semibold text-[#F5F3EF]">No route rankings found</h4>
            <p className="text-xs text-[#A39E93] mt-1 max-w-sm">
              No completed or active rides have been recorded across geographic zones yet.
            </p>
          </div>
        )}

        {/* 4. Live Leaderboard Rows */}
        {!loading && !errorMsg && routes && routes.length > 0 && (
          <div className="space-y-2">
            {routes.map((route, idx) => {
              const rank = idx + 1
              const pct = totalTopRides > 0 ? (route.ride_count / totalTopRides) * 100 : 0
              const barWidthPct = (route.ride_count / maxRideCount) * 100
              const isHovered = hoveredIdx === idx

              // Rank styling
              const isTop1 = rank === 1
              const isTop3 = rank <= 3

              return (
                <motion.div
                  key={`${route.pickup_city}-${route.dropoff_city}-${idx}`}
                  initial={{ opacity: 0, y: 6 }}
                  animate={{ opacity: 1, y: 0 }}
                  transition={{ duration: 0.25, delay: idx * 0.03 }}
                  onMouseEnter={() => setHoveredIdx(idx)}
                  onMouseLeave={() => setHoveredIdx(null)}
                  className={`relative overflow-hidden rounded-xl p-3.5 transition-all border ${
                    isHovered
                      ? 'bg-white/[0.04] border-white/20 shadow-lg scale-[1.005]'
                      : 'bg-white/[0.015] border-white/[0.06] hover:border-white/15'
                  }`}
                >
                  {/* Proportional background frequency bar */}
                  <div
                    className="absolute inset-y-0 left-0 bg-gradient-to-r from-[#E7D7BE]/[0.08] via-[#EA580C]/[0.05] to-transparent pointer-events-none transition-all duration-500 rounded-l-xl"
                    style={{ width: `${barWidthPct}%` }}
                  />

                  <div className="relative z-10 flex flex-col sm:flex-row items-start sm:items-center justify-between gap-3">
                    {/* Left: Rank & Corridor */}
                    <div className="flex items-center gap-3 min-w-0">
                      {/* Rank Badge */}
                      <div
                        className={`w-7 h-7 rounded-lg flex items-center justify-center text-xs font-mono font-bold flex-shrink-0 transition-transform ${
                          isTop1
                            ? 'bg-[#E7D7BE] text-[#08080A] shadow-md shadow-[#E7D7BE]/20 scale-105'
                            : isTop3
                            ? 'bg-white/10 text-[#E7D7BE] border border-[#E7D7BE]/30'
                            : 'bg-white/[0.03] text-[#71717A] border border-white/[0.06]'
                        }`}
                      >
                        #{rank}
                      </div>

                      {/* Route Path */}
                      <div className="flex items-center gap-2 truncate">
                        <div className="flex items-center gap-1.5 truncate">
                          <MapPin className="w-3.5 h-3.5 text-[#E7D7BE] flex-shrink-0" />
                          <span className="text-xs font-semibold text-[#F5F3EF] truncate">
                            {route.pickup_city}
                          </span>
                        </div>

                        <ArrowRight className="w-3 h-3 text-[#71717A] flex-shrink-0" />

                        <div className="flex items-center gap-1.5 truncate">
                          <MapPin className="w-3.5 h-3.5 text-[#EA580C] flex-shrink-0" />
                          <span className="text-xs font-semibold text-[#F5F3EF] truncate">
                            {route.dropoff_city}
                          </span>
                        </div>
                      </div>
                    </div>

                    {/* Right: Ride Count & Proportion */}
                    <div className="flex items-center gap-4 sm:ml-auto flex-shrink-0 w-full sm:w-auto justify-between sm:justify-end">
                      {/* Top volume share badge */}
                      <div
                        className="flex items-center gap-1 text-[11px] font-mono text-[#71717A]"
                        title={`Represents ${pct.toFixed(1)}% of the cumulative volume across the top ${routes.length} returned routes (${totalTopRides.toLocaleString()} rides).`}
                      >
                        <span className="text-[#A39E93] font-semibold">{pct.toFixed(1)}%</span>
                        <span className="hidden sm:inline text-[10px]">of top {routes.length}</span>
                      </div>

                      {/* Ride Count Pill */}
                      <div className="flex items-center gap-1.5 px-3 py-1 rounded-lg bg-white/[0.04] border border-white/[0.08] font-mono">
                        <TrendingUp className="w-3 h-3 text-emerald-400" />
                        <span className="text-xs font-bold text-[#F5F3EF]">
                          {route.ride_count.toLocaleString()}
                        </span>
                        <span className="text-[10px] text-[#A39E93]">rides</span>
                      </div>
                    </div>
                  </div>
                </motion.div>
              )
            })}
          </div>
        )}
      </div>

      {/* Footer Info */}
      <div className="pt-3 border-t border-white/[0.05] flex items-center justify-between text-[10px] font-mono text-[#71717A] relative z-10">
        <span>Order: Frequency rank descending</span>
        <span>Store: PostgreSQL projections</span>
      </div>
    </div>
  )
}
