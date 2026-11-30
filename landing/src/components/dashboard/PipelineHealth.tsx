/**
 * PipelineHealth — Milestone 5B
 * Operational Reliability Telemetry displaying Kafka & consumer pipeline metrics.
 * Consumes GET /api/v1/metrics/pipeline.
 * Obsidian Noir & Champagne Gold luxury analytics styling.
 */
import React, { useState, useEffect, useCallback } from 'react'
import { motion } from 'framer-motion'
import {
  Copy,
  RotateCcw,
  AlertOctagon,
  Clock,
  RefreshCw,
  AlertTriangle,
  GitBranch,
  ShieldCheck,
} from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { PipelineStats } from '../../api/types'

interface PipelineHealthProps {
  className?: string
  showTitle?: boolean
}

function fmtLatency(ms: number | null | undefined): string {
  if (ms == null) return '—'
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)}s`
  return `${Math.round(ms)}ms`
}

function fmtCount(n: number | null | undefined): string {
  if (n == null) return '—'
  return n.toLocaleString()
}

export const PipelineHealth: React.FC<PipelineHealthProps> = ({
  className = '',
  showTitle = true,
}) => {
  const [stats, setStats] = useState<PipelineStats | null>(null)
  const [loading, setLoading] = useState<boolean>(true)
  const [errorMsg, setErrorMsg] = useState<string | null>(null)

  const fetchPipelineStats = useCallback(async () => {
    setLoading(true)
    setErrorMsg(null)

    try {
      const res = await apiClient.getPipelineStats({ timeoutMs: 8000 })
      setStats(res)
      setErrorMsg(null)
    } catch (err: unknown) {
      setStats(null)
      const msg =
        err instanceof ApiClientError
          ? err.message
          : err instanceof Error
          ? err.message
          : 'Failed to fetch pipeline telemetry'
      setErrorMsg(msg)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void fetchPipelineStats()
  }, [fetchPipelineStats])

  return (
    <div className={`space-y-4 ${className}`}>
      {/* Optional Section Header */}
      {showTitle && (
        <div className="flex flex-col sm:flex-row items-start sm:items-center justify-between gap-3 pb-2">
          <div>
            <div className="flex items-center gap-2">
              <h3 className="text-sm font-bold text-[#F5F3EF] tracking-tight">
                Pipeline Operational Health
              </h3>
              <span className="inline-flex items-center gap-1 text-[10px] font-mono px-2 py-0.5 rounded-full bg-purple-500/10 text-purple-300 border border-purple-500/20">
                <GitBranch className="w-3 h-3 text-purple-400" />
                <span>Stream Invariants</span>
              </span>
            </div>
            <p className="text-xs text-[#A39E93] mt-0.5">
              Durable atomic counters, transient retry attempts, dead letter quarantine, and p95 latency
            </p>
          </div>

          <button
            onClick={fetchPipelineStats}
            disabled={loading}
            className="p-1.5 text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.05] rounded-xl border border-white/[0.08] transition-all disabled:opacity-50"
            title="Refresh pipeline telemetry"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
          </button>
        </div>
      )}

      {/* Error State Banner */}
      {!loading && errorMsg && (
        <div className="flex items-center justify-between p-4 rounded-xl bg-rose-500/[0.04] border border-rose-500/20 text-rose-400 text-xs font-mono">
          <div className="flex items-center gap-2">
            <AlertTriangle className="w-4 h-4 flex-shrink-0" />
            <span>Telemetry error: {errorMsg}</span>
          </div>
          <button
            onClick={fetchPipelineStats}
            className="px-2.5 py-1 rounded bg-white/10 hover:bg-white/20 text-white transition-all text-xs"
          >
            Retry
          </button>
        </div>
      )}

      {/* 4 Telemetry Cards Grid */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
        {/* Card 1: Duplicate Events Ignored */}
        <motion.div
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.25, delay: 0.05 }}
          className="bg-[#0E0E12] rounded-2xl p-5 border border-white/[0.08] shadow-lg relative overflow-hidden group hover:border-white/20 transition-all"
        >
          <div className="flex items-center justify-between text-[#A39E93] text-xs font-medium mb-3">
            <span>Duplicate Events Ignored</span>
            <div className="w-8 h-8 rounded-lg bg-white/[0.03] border border-white/[0.06] flex items-center justify-center">
              <Copy className="w-4 h-4 text-[#E7D7BE]" />
            </div>
          </div>

          <div className="text-2xl font-bold font-mono text-[#F5F3EF] mb-1 tracking-tight">
            {loading ? (
              <div className="h-7 w-20 bg-white/[0.05] rounded animate-pulse" />
            ) : (
              fmtCount(stats?.duplicates_ignored)
            )}
          </div>

          <div className="flex items-center gap-1.5 text-[10px] font-mono text-[#71717A] pt-2 border-t border-white/[0.05] mt-2">
            <ShieldCheck className="w-3 h-3 text-emerald-400" />
            <span>Idempotency deduplication</span>
          </div>
        </motion.div>

        {/* Card 2: Transient Retries */}
        <motion.div
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.25, delay: 0.1 }}
          className="bg-[#0E0E12] rounded-2xl p-5 border border-white/[0.08] shadow-lg relative overflow-hidden group hover:border-white/20 transition-all"
        >
          <div className="flex items-center justify-between text-[#A39E93] text-xs font-medium mb-3">
            <span>Transient Retries</span>
            <div className="w-8 h-8 rounded-lg bg-white/[0.03] border border-white/[0.06] flex items-center justify-center">
              <RotateCcw className="w-4 h-4 text-blue-400" />
            </div>
          </div>

          <div className="text-2xl font-bold font-mono text-[#F5F3EF] mb-1 tracking-tight">
            {loading ? (
              <div className="h-7 w-20 bg-white/[0.05] rounded animate-pulse" />
            ) : (
              fmtCount(stats?.transient_retries)
            )}
          </div>

          <div className="flex items-center gap-1.5 text-[10px] font-mono text-[#71717A] pt-2 border-t border-white/[0.05] mt-2">
            <span className="w-1.5 h-1.5 rounded-full bg-blue-400" />
            <span>Exponential backoff recovery</span>
          </div>
        </motion.div>

        {/* Card 3: Dead Letter Queue */}
        <motion.div
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.25, delay: 0.15 }}
          className="bg-[#0E0E12] rounded-2xl p-5 border border-white/[0.08] shadow-lg relative overflow-hidden group hover:border-white/20 transition-all"
        >
          <div className="flex items-center justify-between text-[#A39E93] text-xs font-medium mb-3">
            <span>Dead Letter Queue (DLQ)</span>
            <div className="w-8 h-8 rounded-lg bg-white/[0.03] border border-white/[0.06] flex items-center justify-center">
              <AlertOctagon className="w-4 h-4 text-amber-400" />
            </div>
          </div>

          <div className="text-2xl font-bold font-mono text-[#F5F3EF] mb-1 tracking-tight">
            {loading ? (
              <div className="h-7 w-20 bg-white/[0.05] rounded animate-pulse" />
            ) : (
              fmtCount(stats?.total_dlq_events)
            )}
          </div>

          <div className="flex items-center gap-1.5 text-[10px] font-mono text-[#71717A] pt-2 border-t border-white/[0.05] mt-2">
            <span
              className={`w-1.5 h-1.5 rounded-full ${
                (stats?.total_dlq_events ?? 0) > 0 ? 'bg-amber-400' : 'bg-[#71717A]'
              }`}
            />
            <span>
              {(stats?.total_dlq_events ?? 0) > 0
                ? 'Quarantined in dead_letter_events'
                : 'Zero records in dead_letter_events'}
            </span>
          </div>
        </motion.div>

        {/* Card 4: P95 Ingestion Latency */}
        <motion.div
          initial={{ opacity: 0, y: 8 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.25, delay: 0.2 }}
          className="bg-[#0E0E12] rounded-2xl p-5 border border-white/[0.08] shadow-lg relative overflow-hidden group hover:border-white/20 transition-all"
        >
          <div className="flex items-center justify-between text-[#A39E93] text-xs font-medium mb-3">
            <span>p95 Ingestion Latency</span>
            <div className="w-8 h-8 rounded-lg bg-white/[0.03] border border-white/[0.06] flex items-center justify-center">
              <Clock className="w-4 h-4 text-[#EA580C]" />
            </div>
          </div>

          <div className="text-2xl font-bold font-mono text-[#F5F3EF] mb-1 tracking-tight">
            {loading ? (
              <div className="h-7 w-20 bg-white/[0.05] rounded animate-pulse" />
            ) : (
              fmtLatency(stats?.p95_ingestion_latency_ms)
            )}
          </div>

          <div className="flex items-center gap-1.5 text-[10px] font-mono text-[#71717A] pt-2 border-t border-white/[0.05] mt-2">
            <span className="w-1.5 h-1.5 rounded-full bg-[#EA580C]" />
            <span>95th percentile (produced $\to$ ingested)</span>
          </div>
        </motion.div>
      </div>
    </div>
  )
}
