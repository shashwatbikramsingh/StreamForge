/**
 * OverviewSection — Milestone 3
 * Live KPI cards wired to GET /api/v1/metrics/overview
 * Obsidian Noir design system, real PostgreSQL data, polling every 30 seconds
 */
import React, { useState, useEffect, useCallback } from 'react'
import { motion, AnimatePresence } from 'framer-motion'
import {
  Activity,
  TrendingUp,
  Layers,
  IndianRupee,
  Car,
  RefreshCw,
  Clock,
  CheckCircle2,
  AlertTriangle,
  Sparkles,
  ArrowRight,
  Database,
} from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { MetricsOverview } from '../../api/types'
import {
  KpiCard,
  KpiCardSkeleton,
  KpiCardError,
} from './KpiCard'
import { EventVolumeChart } from './EventVolumeChart'
import { RideStatusChart } from './RideStatusChart'
import { TopRoutesTable } from './TopRoutesTable'
import { PipelineHealth } from './PipelineHealth'
import type { DashboardSection } from './DashboardNavigation'

// ─── Formatting Utilities ─────────────────────────────────────────────────────

function fmtCompact(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`
  return String(n)
}

function fmtCurrency(n: number, currency = 'INR'): string {
  if (n >= 1_000_000)
    return `${currency === 'INR' ? '₹' : currency}${(n / 1_000_000).toFixed(2)}M`
  if (n >= 1_000)
    return `${currency === 'INR' ? '₹' : currency}${(n / 1_000).toFixed(1)}K`
  return `${currency === 'INR' ? '₹' : currency}${n.toFixed(2)}`
}

function fmtRate(n: number | null | undefined): string {
  if (n == null) return '—'
  return `${n.toFixed(2)}%`
}

function relativeTime(isoTs: string): string {
  try {
    const delta = Math.floor((Date.now() - new Date(isoTs).getTime()) / 1000)
    if (delta < 5) return 'just now'
    if (delta < 60) return `${delta}s ago`
    if (delta < 3600) return `${Math.floor(delta / 60)}m ago`
    return `${Math.floor(delta / 3600)}h ago`
  } catch {
    return '—'
  }
}

// ─── Stat Pill ───────────────────────────────────────────────────────────────

const StatPill: React.FC<{ label: string; value: string; colorClass?: string }> = ({
  label,
  value,
  colorClass = 'text-[#A39E93]',
}) => (
  <div className="flex flex-col items-center px-3 py-2 rounded-xl bg-white/[0.03] border border-white/[0.06] min-w-[72px]">
    <span className={`text-sm font-bold font-mono ${colorClass}`}>{value}</span>
    <span className="text-[10px] text-[#71717A] mt-0.5 text-center leading-tight">{label}</span>
  </div>
)

// ─── Overview Section ─────────────────────────────────────────────────────────

interface OverviewSectionProps {
  onNavigateSection: (section: DashboardSection) => void
}

type LoadState = 'loading' | 'success' | 'error'

const POLL_INTERVAL_MS = 30_000

export const OverviewSection: React.FC<OverviewSectionProps> = ({ onNavigateSection }) => {
  const [data, setData] = useState<MetricsOverview | null>(null)
  const [loadState, setLoadState] = useState<LoadState>('loading')
  const [errorMsg, setErrorMsg] = useState<string | null>(null)
  const [lastFetched, setLastFetched] = useState<string | null>(null)
  const [isRefreshing, setIsRefreshing] = useState(false)

  const fetchMetrics = useCallback(async (manual = false) => {
    if (manual) setIsRefreshing(true)
    try {
      const result = await apiClient.getMetricsOverview({}, { timeoutMs: 8000 })
      setData(result)
      setLoadState('success')
      setErrorMsg(null)
      setLastFetched(new Date().toISOString())
    } catch (err: unknown) {
      const msg =
        err instanceof ApiClientError
          ? err.message
          : err instanceof Error
          ? err.message
          : 'Unknown error'
      setErrorMsg(msg)
      setLoadState('error')
    } finally {
      if (manual) setIsRefreshing(false)
    }
  }, [])

  useEffect(() => {
    void fetchMetrics()
    const interval = setInterval(() => {
      void fetchMetrics()
    }, POLL_INTERVAL_MS)
    return () => clearInterval(interval)
  }, [fetchMetrics])

  // ─── Derived values ──────────────────────────────────────────────────────

  const totalEvents = data?.total_events ?? 0
  const completedRides = data?.completed_rides ?? 0
  const cancellationRate = data?.cancellation_rate ?? 0
  const fareTotal = data?.total_completed_fare_inr ?? (typeof data?.completed_fare_total === 'number' ? data.completed_fare_total : 0)
  const activeDrivers = data?.active_drivers ?? data?.active_rides ?? 0
  const successRate = data?.success_rate_percent ?? null
  const duplicates = data?.duplicate_events ?? 0
  const failedEvents = data?.failed_events ?? 0
  const currency = data?.currency ?? 'INR'
  const dataSource = data?.data_source ?? 'postgresql'
  const p95 = data?.p95_ingestion_latency_ms ?? null

  // ─── KPI Definitions ─────────────────────────────────────────────────────

  const kpiCards = [
    {
      label: 'Total Events Ingested',
      value: loadState === 'success' ? fmtCompact(totalEvents) : '—',
      icon: Activity,
      accentClass: 'text-[#E7D7BE]',
      subtext: `PostgreSQL · ${dataSource}`,
      trend: 'neutral' as const,
    },
    {
      label: 'Completed Rides',
      value: loadState === 'success' ? fmtCompact(completedRides) : '—',
      icon: TrendingUp,
      accentClass: 'text-emerald-400',
      subtext: 'Ride cohort · terminal state',
      trend: 'up' as const,
    },
    {
      label: 'Cancellation Rate',
      value: loadState === 'success' ? fmtRate(cancellationRate) : '—',
      icon: Layers,
      accentClass: cancellationRate > 10 ? 'text-rose-400' : cancellationRate > 5 ? 'text-amber-400' : 'text-emerald-400',
      subtext: 'of eligible terminal rides',
      trend: cancellationRate < 5 ? 'up' as const : cancellationRate > 15 ? 'down' as const : 'neutral' as const,
      trendLabel: cancellationRate < 5 ? 'Healthy' : cancellationRate > 15 ? 'High' : 'Moderate',
    },
    {
      label: 'Gross Fare Revenue',
      value: loadState === 'success' ? fmtCurrency(fareTotal, currency) : '—',
      icon: IndianRupee,
      accentClass: 'text-[#EA580C]',
      subtext: `${currency} · completed rides only`,
      trend: 'up' as const,
    },
    {
      label: 'Active Drivers',
      value: loadState === 'success' ? String(activeDrivers) : '—',
      icon: Car,
      accentClass: 'text-blue-400',
      subtext: 'Live driver pool',
      trend: 'neutral' as const,
    },
  ]

  return (
    <motion.div
      key="overview"
      initial={{ opacity: 0, y: 10 }}
      animate={{ opacity: 1, y: 0 }}
      exit={{ opacity: 0, y: -10 }}
      transition={{ duration: 0.3 }}
      className="space-y-6"
    >
      {/* ── Welcome Banner ─────────────────────────────────────────────── */}
      <div className="relative overflow-hidden rounded-2xl bg-gradient-to-r from-[#0E0E12] via-[#14141A] to-[#0E0E12] border border-white/[0.08] p-6 shadow-2xl">
        <div className="absolute top-0 right-0 w-80 h-full bg-gradient-to-l from-[#E7D7BE]/5 to-transparent pointer-events-none" />
        <div className="relative z-10 flex flex-col md:flex-row items-start md:items-center justify-between gap-4">
          <div>
            <div className="inline-flex items-center gap-2 px-2.5 py-1 rounded-full bg-[#E7D7BE]/10 border border-[#E7D7BE]/20 text-[#E7D7BE] text-xs font-mono mb-2">
              <Sparkles className="w-3.5 h-3.5" />
              <span>Day 11 — Real-Time Analytics Studio</span>
            </div>
            <h2 className="text-xl sm:text-2xl font-bold text-[#F5F3EF] tracking-tight">
              Streaming Operations Overview
            </h2>
            <p className="text-xs sm:text-sm text-[#A39E93] mt-1 max-w-2xl leading-relaxed">
              Live projections from Apache Kafka → PostgreSQL 16 via the read-only FastAPI analytics engine.
            </p>
          </div>

          <div className="flex items-center gap-2 flex-wrap">
            {/* Refresh button */}
            <button
              onClick={() => fetchMetrics(true)}
              disabled={isRefreshing || loadState === 'loading'}
              className="px-3.5 py-2 bg-white/[0.04] hover:bg-white/[0.08] border border-white/15 rounded-xl text-xs font-semibold text-[#F5F3EF] flex items-center gap-1.5 transition-all disabled:opacity-50 disabled:cursor-not-allowed"
              title="Refresh metrics"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${isRefreshing ? 'animate-spin' : ''}`} />
              <span>{isRefreshing ? 'Refreshing…' : 'Refresh'}</span>
            </button>

            <button
              onClick={() => onNavigateSection('events')}
              className="px-4 py-2 bg-[#E7D7BE] text-[#08080A] rounded-xl text-xs font-bold tracking-tight hover:bg-white transition-all flex items-center gap-1.5 shadow-lg shadow-[#E7D7BE]/10"
            >
              Inspect Live Events
              <ArrowRight className="w-3.5 h-3.5" />
            </button>
          </div>
        </div>

        {/* Last-fetched timestamp */}
        {lastFetched && (
          <div className="relative z-10 mt-3 flex items-center gap-1.5 text-[10px] font-mono text-[#71717A]">
            <Clock className="w-3 h-3" />
            <span>Snapshot taken {relativeTime(lastFetched)} · auto-refreshes every 30s</span>
          </div>
        )}
      </div>

      {/* ── Error Banner ───────────────────────────────────────────────── */}
      <AnimatePresence>
        {loadState === 'error' && (
          <motion.div
            initial={{ opacity: 0, height: 0 }}
            animate={{ opacity: 1, height: 'auto' }}
            exit={{ opacity: 0, height: 0 }}
            className="flex items-start gap-3 px-4 py-3 rounded-xl bg-rose-500/5 border border-rose-500/20 text-rose-400 text-xs"
          >
            <AlertTriangle className="w-4 h-4 flex-shrink-0 mt-0.5" />
            <div>
              <p className="font-semibold">Could not reach the analytics API</p>
              <p className="text-rose-300/70 mt-0.5 font-mono">{errorMsg}</p>
              <button
                onClick={() => fetchMetrics(true)}
                className="mt-1.5 underline underline-offset-2 text-rose-300 hover:text-rose-200 transition-colors"
              >
                Try again
              </button>
            </div>
          </motion.div>
        )}
      </AnimatePresence>

      {/* ── KPI Cards Grid ─────────────────────────────────────────────── */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-5 gap-4">
        {loadState === 'loading'
          ? kpiCards.map((k, i) => (
              <KpiCardSkeleton key={i} label={k.label} icon={k.icon} accentClass={k.accentClass} />
            ))
          : loadState === 'error'
          ? kpiCards.map((k, i) => (
              <KpiCardError key={i} label={k.label} icon={k.icon} />
            ))
          : kpiCards.map((k, i) => (
              <KpiCard
                key={k.label}
                label={k.label}
                value={k.value}
                icon={k.icon}
                accentClass={k.accentClass}
                subtext={k.subtext}
                trend={k.trend}
                trendLabel={'trendLabel' in k ? k.trendLabel : undefined}
                delay={i * 0.06}
              />
            ))}
      </div>

      {/* ── Secondary Stats Row ────────────────────────────────────────── */}
      {loadState === 'success' && data && (
        <motion.div
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.35, delay: 0.35 }}
          className="flex items-center gap-3 flex-wrap"
        >
          <div className="flex items-center gap-1.5 text-[10px] font-mono text-[#71717A] mr-1">
            <Database className="w-3 h-3" />
            <span>Secondary signals:</span>
          </div>
          {successRate != null && (
            <StatPill
              label="Success Rate"
              value={`${successRate.toFixed(1)}%`}
              colorClass={successRate > 95 ? 'text-emerald-400' : 'text-amber-400'}
            />
          )}
          <StatPill
            label="Duplicates"
            value={fmtCompact(duplicates)}
            colorClass="text-[#A39E93]"
          />
          <StatPill
            label="Failed Events"
            value={fmtCompact(failedEvents)}
            colorClass={failedEvents > 100 ? 'text-rose-400' : 'text-[#A39E93]'}
          />
          {p95 != null && (
            <StatPill
              label="p95 Latency"
              value={p95 > 1000 ? `${(p95 / 1000).toFixed(1)}s` : `${Math.round(p95)}ms`}
              colorClass={p95 > 5000 ? 'text-amber-400' : 'text-[#A39E93]'}
            />
          )}
          <div className="flex items-center gap-1 text-[10px] font-mono text-emerald-400 ml-auto">
            <CheckCircle2 className="w-3 h-3" />
            <span>Live · PostgreSQL</span>
          </div>
        </motion.div>
      )}

      {/* ── Visual Analytics Charts (M4) ────────────────────────────── */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-6">
        <div className="lg:col-span-2">
          <EventVolumeChart />
        </div>
        <div className="lg:col-span-1">
          <RideStatusChart />
        </div>
      </div>

      {/* ── Pipeline Operational Health (M5B) ────────────────────────── */}
      <PipelineHealth />

      {/* ── Geographic Top Routes Leaderboard (M5A) ──────────────────── */}
      <TopRoutesTable />
    </motion.div>
  )
}
