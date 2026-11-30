/**
 * EventVolumeChart — Milestone 4A
 * Native SVG Area/Line Chart displaying streaming event volume over time.
 * Consumes GET /api/v1/metrics/events-over-time with time-range filtering.
 * Obsidian Noir & Champagne Gold luxury analytics styling.
 */
import React, { useState, useEffect, useCallback, useMemo, useRef } from 'react'
import { motion, AnimatePresence } from 'framer-motion'
import { BarChart3, Clock, AlertTriangle, RefreshCw, Zap } from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { EventsOverTime } from '../../api/types'

export type TimeFilter = '1h' | '24h' | '7d' | 'all'

interface TimeFilterOption {
  key: TimeFilter
  label: string
  interval: 'minute' | 'hour' | 'day'
  durationMs?: number
}

const TIME_FILTERS: TimeFilterOption[] = [
  { key: '1h', label: 'Last 1h', interval: 'minute', durationMs: 60 * 60 * 1000 },
  { key: '24h', label: 'Last 24h', interval: 'hour', durationMs: 24 * 60 * 60 * 1000 },
  { key: '7d', label: 'Last 7d', interval: 'day', durationMs: 7 * 24 * 60 * 60 * 1000 },
  { key: 'all', label: 'All Time', interval: 'hour' },
]

function formatBucketLabel(iso: string, filter: TimeFilter): string {
  try {
    const d = new Date(iso)
    if (isNaN(d.getTime())) return iso
    if (filter === '1h') {
      return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
    }
    if (filter === '24h') {
      return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
    }
    return `${d.getMonth() + 1}/${d.getDate()}`
  } catch {
    return iso
  }
}

function formatFullTimestamp(iso: string): string {
  try {
    const d = new Date(iso)
    if (isNaN(d.getTime())) return iso
    return d.toUTCString().replace('GMT', 'UTC')
  } catch {
    return iso
  }
}

function fmtNumber(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`
  return String(n)
}

export const EventVolumeChart: React.FC = () => {
  const [selectedFilter, setSelectedFilter] = useState<TimeFilter>('24h')
  const [data, setData] = useState<EventsOverTime | null>(null)
  const [loading, setLoading] = useState<boolean>(true)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)
  const [hoveredIndex, setHoveredIndex] = useState<number | null>(null)

  // Request race-condition counter
  const latestReqIdRef = useRef<number>(0)

  const fetchEventVolume = useCallback(async (filterKey: TimeFilter) => {
    const reqId = ++latestReqIdRef.current
    setLoading(true)
    setErrorMsg(null)

    const opt = TIME_FILTERS.find((f) => f.key === filterKey) || TIME_FILTERS[1]
    const now = new Date()
    const fromTime = opt.durationMs ? new Date(now.getTime() - opt.durationMs).toISOString() : undefined
    const toTime = opt.durationMs ? now.toISOString() : undefined

    try {
      const res = await apiClient.getEventsOverTime(
        {
          interval: opt.interval,
          from: fromTime,
          to: toTime,
        },
        { timeoutMs: 8000 }
      )

      if (reqId === latestReqIdRef.current) {
        setData(res)
        setErrorMsg(null)
      }
    } catch (err: unknown) {
      if (reqId === latestReqIdRef.current) {
        setData(null)
        const msg =
          err instanceof ApiClientError
            ? err.message
            : err instanceof Error
            ? err.message
            : 'Failed to fetch event volume data'
        setErrorMsg(msg)
      }
    } finally {
      if (reqId === latestReqIdRef.current) {
        setLoading(false)
      }
    }
  }, [])

  useEffect(() => {
    void fetchEventVolume(selectedFilter)
  }, [fetchEventVolume, selectedFilter])

  // Aggregate buckets by timestamp (if grouped by event_type) and sort chronologically
  const aggregatedPoints = useMemo(() => {
    if (!data || !Array.isArray(data.buckets) || data.buckets.length === 0) {
      return []
    }

    const byTime = new Map<string, { bucket: string; count: number; eventTypes: Set<string> }>()
    for (const b of data.buckets) {
      if (!b.bucket) continue
      const existing = byTime.get(b.bucket)
      if (existing) {
        existing.count += Number(b.count) || 0
        if (b.event_type) existing.eventTypes.add(b.event_type)
      } else {
        const set = new Set<string>()
        if (b.event_type) set.add(b.event_type)
        byTime.set(b.bucket, {
          bucket: b.bucket,
          count: Number(b.count) || 0,
          eventTypes: set,
        })
      }
    }

    const arr = Array.from(byTime.values())
    arr.sort((a, b) => new Date(a.bucket).getTime() - new Date(b.bucket).getTime())
    return arr
  }, [data])

  const totalEventsInRange = useMemo(() => {
    return aggregatedPoints.reduce((acc, p) => acc + p.count, 0)
  }, [aggregatedPoints])

  const peakBucket = useMemo(() => {
    if (aggregatedPoints.length === 0) return null
    return aggregatedPoints.reduce((max, p) => (p.count > max.count ? p : max), aggregatedPoints[0])
  }, [aggregatedPoints])

  // SVG Dimension Constants
  const SVG_WIDTH = 700
  const SVG_HEIGHT = 260
  const PAD_LEFT = 50
  const PAD_RIGHT = 24
  const PAD_TOP = 24
  const PAD_BOTTOM = 36

  const plotW = SVG_WIDTH - PAD_LEFT - PAD_RIGHT
  const plotH = SVG_HEIGHT - PAD_TOP - PAD_BOTTOM

  // Calculate scales and coordinate points
  const { maxCount, minCount, yTicks, coords } = useMemo(() => {
    if (aggregatedPoints.length === 0) {
      return { maxCount: 10, minCount: 0, yTicks: [0, 5, 10], coords: [] }
    }

    const counts = aggregatedPoints.map((p) => p.count)
    const rawMax = Math.max(...counts)
    const rawMin = Math.min(...counts)

    // Ensure nice rounding for Y max
    let ceiling = rawMax <= 10 ? 10 : Math.ceil(rawMax * 1.15)
    if (ceiling % 2 !== 0) ceiling += 1
    const floor = Math.max(0, rawMin < 0 ? rawMin : 0)

    const tickSteps = 4
    const ticks: number[] = []
    for (let i = 0; i <= tickSteps; i++) {
      ticks.push(Math.round(floor + (i / tickSteps) * (ceiling - floor)))
    }

    const n = aggregatedPoints.length
    const points = aggregatedPoints.map((p, idx) => {
      const x = n > 1 ? PAD_LEFT + (idx / (n - 1)) * plotW : PAD_LEFT + plotW / 2
      const ratio = ceiling > floor ? (p.count - floor) / (ceiling - floor) : 0
      const y = PAD_TOP + plotH - ratio * plotH
      return { x, y, point: p }
    })

    return { maxCount: ceiling, minCount: floor, yTicks: ticks, coords: points }
  }, [aggregatedPoints, plotW, plotH])

  // SVG Area and Line Paths
  const { linePath, areaPath } = useMemo(() => {
    if (coords.length === 0) return { linePath: '', areaPath: '' }
    if (coords.length === 1) {
      const pt = coords[0]
      return {
        linePath: `M ${pt.x - 10} ${pt.y} L ${pt.x + 10} ${pt.y}`,
        areaPath: `M ${pt.x - 10} ${pt.y} L ${pt.x + 10} ${pt.y} L ${pt.x + 10} ${PAD_TOP + plotH} L ${pt.x - 10} ${PAD_TOP + plotH} Z`,
      }
    }

    let d = `M ${coords[0].x} ${coords[0].y}`
    for (let i = 1; i < coords.length; i++) {
      // Smooth cubic bezier or straight segment
      const prev = coords[i - 1]
      const curr = coords[i]
      const cpx = (prev.x + curr.x) / 2
      d += ` C ${cpx} ${prev.y}, ${cpx} ${curr.y}, ${curr.x} ${curr.y}`
    }

    const first = coords[0]
    const last = coords[coords.length - 1]
    const baselineY = PAD_TOP + plotH
    const area = `${d} L ${last.x} ${baselineY} L ${first.x} ${baselineY} Z`

    return { linePath: d, areaPath: area }
  }, [coords, plotH])

  // X-Axis tick label selections (maximum 6 evenly spaced labels)
  const xTicks = useMemo(() => {
    if (coords.length <= 1) return coords
    const count = Math.min(coords.length, 6)
    const step = (coords.length - 1) / (count - 1)
    const result: typeof coords = []
    for (let i = 0; i < count; i++) {
      const idx = Math.min(Math.round(i * step), coords.length - 1)
      if (!result.includes(coords[idx])) {
        result.push(coords[idx])
      }
    }
    return result
  }, [coords])

  const hoveredPoint = hoveredIndex !== null && coords[hoveredIndex] ? coords[hoveredIndex] : null

  return (
    <div className="bg-[#0E0E12] rounded-2xl p-6 border border-white/[0.08] shadow-xl flex flex-col justify-between relative overflow-hidden group">
      {/* Subtle background warm amber glow */}
      <div className="absolute top-0 right-0 w-96 h-48 bg-gradient-to-bl from-[#EA580C]/5 via-[#E7D7BE]/3 to-transparent pointer-events-none -z-0" />

      {/* Header Row */}
      <div className="flex flex-col sm:flex-row items-start sm:items-center justify-between gap-4 pb-4 border-b border-white/[0.06] relative z-10">
        <div>
          <div className="flex items-center gap-2">
            <h3 className="text-sm font-bold text-[#F5F3EF] tracking-tight">Event Volume Over Time</h3>
            <span className="inline-flex items-center gap-1 text-[10px] font-mono px-2 py-0.5 rounded-full bg-[#E7D7BE]/10 text-[#E7D7BE] border border-[#E7D7BE]/20">
              <Zap className="w-3 h-3 text-[#EA580C]" />
              <span>Real-Time Stream</span>
            </span>
          </div>
          <p className="text-xs text-[#A39E93] mt-0.5">
            Aggregated ingestion frequency across PostgreSQL <code className="text-[#E7D7BE]">processed_events</code>
          </p>
        </div>

        {/* Filter Controls */}
        <div className="flex items-center gap-1 p-1 bg-white/[0.03] border border-white/[0.08] rounded-xl">
          {TIME_FILTERS.map((f) => (
            <button
              key={f.key}
              onClick={() => setSelectedFilter(f.key)}
              className={`px-2.5 py-1 text-xs font-semibold rounded-lg transition-all ${
                selectedFilter === f.key
                  ? 'bg-[#E7D7BE] text-[#08080A] shadow-md shadow-[#E7D7BE]/10'
                  : 'text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.04]'
              }`}
            >
              {f.label}
            </button>
          ))}

          <button
            onClick={() => fetchEventVolume(selectedFilter)}
            disabled={loading}
            className="p-1 text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.05] rounded-lg transition-all ml-1 disabled:opacity-50"
            title="Refresh event volume"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
          </button>
        </div>
      </div>

      {/* Stats Summary Banner */}
      {!loading && !errorMsg && aggregatedPoints.length > 0 && (
        <div className="flex items-center gap-6 py-3 px-4 my-2 rounded-xl bg-white/[0.02] border border-white/[0.04] text-xs font-mono relative z-10">
          <div>
            <span className="text-[#71717A] text-[10px] uppercase block">Range Ingestion</span>
            <span className="text-[#F5F3EF] font-bold text-sm">{fmtNumber(totalEventsInRange)} events</span>
          </div>
          {peakBucket && (
            <div className="border-l border-white/[0.06] pl-6">
              <span className="text-[#71717A] text-[10px] uppercase block">Peak Frequency</span>
              <span className="text-[#EA580C] font-bold text-sm">
                {fmtNumber(peakBucket.count)} <span className="text-[11px] font-normal text-[#A39E93]">at {formatBucketLabel(peakBucket.bucket, selectedFilter)}</span>
              </span>
            </div>
          )}
          <div className="border-l border-white/[0.06] pl-6 ml-auto hidden md:block">
            <span className="text-[#71717A] text-[10px] uppercase block">Bucket Size</span>
            <span className="text-[#E7D7BE] font-bold text-xs uppercase">{data?.interval ?? 'hour'}</span>
          </div>
        </div>
      )}

      {/* Chart Canvas Area */}
      <div className="relative w-full h-72 flex items-center justify-center my-1 z-10">
        {/* 1. Loading Skeleton State */}
        {loading && (
          <div className="w-full h-full flex flex-col items-center justify-center space-y-4 animate-pulse">
            <div className="w-full h-48 bg-white/[0.02] rounded-xl border border-white/[0.05] flex items-end px-6 pb-4 gap-2">
              {[40, 65, 30, 85, 45, 90, 60, 75, 50, 95, 70, 80].map((h, i) => (
                <div
                  key={i}
                  className="flex-1 bg-white/[0.04] rounded-t"
                  style={{ height: `${h}%` }}
                />
              ))}
            </div>
            <div className="flex items-center gap-2 text-xs font-mono text-[#71717A]">
              <Clock className="w-3.5 h-3.5 animate-spin" />
              <span>Querying PostgreSQL date_trunc buckets…</span>
            </div>
          </div>
        )}

        {/* 2. Error State */}
        {!loading && errorMsg && (
          <div className="w-full h-full flex flex-col items-center justify-center text-center p-6 rounded-xl bg-rose-500/[0.03] border border-rose-500/20">
            <div className="w-10 h-10 rounded-xl bg-rose-500/10 border border-rose-500/20 flex items-center justify-center mb-3">
              <AlertTriangle className="w-5 h-5 text-rose-400" />
            </div>
            <h4 className="text-sm font-semibold text-[#F5F3EF]">Could not load event volume</h4>
            <p className="text-xs text-rose-300/80 font-mono mt-1 max-w-md break-words">{errorMsg}</p>
            <button
              onClick={() => fetchEventVolume(selectedFilter)}
              className="mt-4 px-4 py-1.5 text-xs font-semibold text-[#F5F3EF] bg-white/[0.05] hover:bg-white/[0.1] border border-white/15 rounded-lg transition-all flex items-center gap-1.5"
            >
              <RefreshCw className="w-3 h-3" />
              <span>Retry Query</span>
            </button>
          </div>
        )}

        {/* 3. Empty Data State */}
        {!loading && !errorMsg && aggregatedPoints.length === 0 && (
          <div className="w-full h-full flex flex-col items-center justify-center text-center p-6 rounded-xl bg-white/[0.01] border border-dashed border-white/10">
            <BarChart3 className="w-8 h-8 text-white/20 mb-2" />
            <h4 className="text-sm font-semibold text-[#F5F3EF]">No events in selected window</h4>
            <p className="text-xs text-[#A39E93] mt-1 max-w-sm">
              The pipeline has not recorded any processed events between the specified start and end time.
            </p>
            <button
              onClick={() => setSelectedFilter('all')}
              className="mt-3 text-xs font-semibold text-[#E7D7BE] hover:underline"
            >
              Switch to All Time
            </button>
          </div>
        )}

        {/* 4. Live Native SVG Chart Canvas */}
        {!loading && !errorMsg && aggregatedPoints.length > 0 && (
          <div className="relative w-full h-full">
            <svg
              viewBox={`0 0 ${SVG_WIDTH} ${SVG_HEIGHT}`}
              className="w-full h-full overflow-visible select-none"
              preserveAspectRatio="none"
              onMouseLeave={() => setHoveredIndex(null)}
            >
              <defs>
                {/* Area Gradient */}
                <linearGradient id="eventVolumeGradient" x1="0" y1="0" x2="0" y2="1">
                  <stop offset="0%" stopColor="#EA580C" stopOpacity="0.32" />
                  <stop offset="60%" stopColor="#E7D7BE" stopOpacity="0.08" />
                  <stop offset="100%" stopColor="#0E0E12" stopOpacity="0.00" />
                </linearGradient>

                {/* Line Gradient */}
                <linearGradient id="eventLineGradient" x1="0" y1="0" x2="1" y2="0">
                  <stop offset="0%" stopColor="#E7D7BE" />
                  <stop offset="50%" stopColor="#EA580C" />
                  <stop offset="100%" stopColor="#F59E0B" />
                </linearGradient>
              </defs>

              {/* Horizontal Y-Axis Grid Lines & Labels */}
              {yTicks.map((val, idx) => {
                const y = PAD_TOP + plotH - (maxCount > minCount ? ((val - minCount) / (maxCount - minCount)) * plotH : 0)
                return (
                  <g key={idx} className="transition-all duration-300">
                    <line
                      x1={PAD_LEFT}
                      y1={y}
                      x2={PAD_LEFT + plotW}
                      y2={y}
                      stroke="rgba(255, 255, 255, 0.06)"
                      strokeDasharray="4 4"
                      strokeWidth="1"
                    />
                    <text
                      x={PAD_LEFT - 10}
                      y={y + 3.5}
                      textAnchor="end"
                      fill="#71717A"
                      fontSize="10"
                      fontFamily="monospace"
                    >
                      {fmtNumber(val)}
                    </text>
                  </g>
                )
              })}

              {/* Area Path Fill */}
              {areaPath && (
                <path
                  d={areaPath}
                  fill="url(#eventVolumeGradient)"
                  className="transition-all duration-500 ease-out"
                />
              )}

              {/* Main Line Stroke */}
              {linePath && (
                <path
                  d={linePath}
                  fill="none"
                  stroke="url(#eventLineGradient)"
                  strokeWidth="2.5"
                  strokeLinecap="round"
                  strokeLinejoin="round"
                  className="transition-all duration-300"
                />
              )}

              {/* X-Axis Tick Labels */}
              {xTicks.map((pt, idx) => (
                <text
                  key={idx}
                  x={pt.x}
                  y={PAD_TOP + plotH + 20}
                  textAnchor="middle"
                  fill="#71717A"
                  fontSize="10"
                  fontFamily="monospace"
                >
                  {formatBucketLabel(pt.point.bucket, selectedFilter)}
                </text>
              ))}

              {/* Hover Crosshair & Data Marker */}
              {hoveredPoint && (
                <g>
                  {/* Vertical Guide Line */}
                  <line
                    x1={hoveredPoint.x}
                    y1={PAD_TOP}
                    x2={hoveredPoint.x}
                    y2={PAD_TOP + plotH}
                    stroke="rgba(231, 215, 190, 0.5)"
                    strokeWidth="1"
                    strokeDasharray="3 3"
                  />

                  {/* Outer Pulsing Ring */}
                  <circle
                    cx={hoveredPoint.x}
                    cy={hoveredPoint.y}
                    r="8"
                    fill="#EA580C"
                    fillOpacity="0.25"
                    className="animate-ping"
                  />

                  {/* Inner Solid Marker */}
                  <circle
                    cx={hoveredPoint.x}
                    cy={hoveredPoint.y}
                    r="4.5"
                    fill="#E7D7BE"
                    stroke="#08080A"
                    strokeWidth="2"
                  />
                </g>
              )}

              {/* Transparent Interactive Hover Slices across width */}
              {coords.map((pt, idx) => {
                const w = plotW / coords.length
                const left = pt.x - w / 2
                return (
                  <rect
                    key={idx}
                    x={Math.max(PAD_LEFT, left)}
                    y={PAD_TOP}
                    width={w}
                    height={plotH}
                    fill="transparent"
                    className="cursor-crosshair"
                    onMouseEnter={() => setHoveredIndex(idx)}
                  />
                )
              })}
            </svg>

            {/* Floating Rich Tooltip */}
            <AnimatePresence>
              {hoveredPoint && (
                <motion.div
                  initial={{ opacity: 0, y: 4, scale: 0.95 }}
                  animate={{ opacity: 1, y: 0, scale: 1 }}
                  exit={{ opacity: 0, scale: 0.95 }}
                  transition={{ duration: 0.15 }}
                  className="absolute pointer-events-none z-30 px-3.5 py-2.5 rounded-xl bg-[#14141A]/95 border border-white/15 shadow-2xl backdrop-blur-md text-xs font-mono"
                  style={{
                    left: `${(hoveredPoint.x / SVG_WIDTH) * 100}%`,
                    top: `${Math.max(10, (hoveredPoint.y / SVG_HEIGHT) * 100 - 30)}%`,
                    transform: hoveredPoint.x > SVG_WIDTH * 0.75 ? 'translate(-100%, -100%)' : 'translate(8px, -100%)',
                  }}
                >
                  <div className="text-[10px] text-[#A39E93] pb-1 border-b border-white/[0.08] mb-1.5 flex items-center gap-1.5">
                    <Clock className="w-3 h-3 text-[#E7D7BE]" />
                    <span>{formatFullTimestamp(hoveredPoint.point.bucket)}</span>
                  </div>
                  <div className="flex items-center justify-between gap-4">
                    <span className="text-[#A39E93]">Event Volume:</span>
                    <span className="text-[#E7D7BE] font-bold text-sm">
                      {hoveredPoint.point.count.toLocaleString()}
                    </span>
                  </div>
                  {hoveredPoint.point.eventTypes && hoveredPoint.point.eventTypes.size > 0 && (
                    <div className="text-[10px] text-[#71717A] mt-1 truncate max-w-[200px]">
                      Types: {Array.from(hoveredPoint.point.eventTypes).join(', ')}
                    </div>
                  )}
                </motion.div>
              )}
            </AnimatePresence>
          </div>
        )}
      </div>

      {/* Footer Info */}
      <div className="pt-3 border-t border-white/[0.05] flex items-center justify-between text-[10px] font-mono text-[#71717A] relative z-10">
        <span>Interval: {data?.interval ?? 'hour'} UTC</span>
        <span>Time basis: event_time</span>
      </div>
    </div>
  )
}
