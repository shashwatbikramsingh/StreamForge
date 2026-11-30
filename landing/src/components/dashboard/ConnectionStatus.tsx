import React, { useState, useEffect, useCallback } from 'react'
import { apiClient } from '../../api/client'
import type { ReadinessStatus } from '../../api/types'
import { RefreshCw, CheckCircle2, AlertCircle, WifiOff } from 'lucide-react'

export interface ConnectionStatusProps {
  onRefresh?: () => void
}

export const ConnectionStatus: React.FC<ConnectionStatusProps> = ({ onRefresh }) => {
  const [status, setStatus] = useState<ReadinessStatus | null>(null)
  const [loading, setLoading] = useState<boolean>(true)
  const [error, setError] = useState<string | null>(null)
  const [latencyMs, setLatencyMs] = useState<number | null>(null)

  const checkConnection = useCallback(async () => {
    setLoading(true)
    const t0 = performance.now()
    try {
      const res = await apiClient.getReadiness({ timeoutMs: 3000 })
      const elapsed = Math.round(performance.now() - t0)
      setStatus(res)
      setLatencyMs(elapsed)
      setError(null)
    } catch (err: unknown) {
      setStatus(null)
      setLatencyMs(null)
      const msg = err instanceof Error ? err.message : 'API offline'
      setError(msg)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    let mounted = true

    const run = async () => {
      try {
        const t0 = performance.now()
        const res = await apiClient.getReadiness({ timeoutMs: 3000 })
        const elapsed = Math.round(performance.now() - t0)
        if (mounted) {
          setStatus(res)
          setLatencyMs(elapsed)
          setError(null)
        }
      } catch (err: unknown) {
        if (mounted) {
          setStatus(null)
          setLatencyMs(null)
          const msg = err instanceof Error ? err.message : 'API offline'
          setError(msg)
        }
      }
    }

    void run()
    const interval = setInterval(() => {
      void run()
    }, 10000)

    return () => {
      mounted = false
      clearInterval(interval)
    }
  }, [])

  const handleManualRefresh = () => {
    checkConnection()
    if (onRefresh) onRefresh()
  }

  const isConnected = status && (status.status === 'ready' || status.database === 'connected' || status.database_connected === true)
  const isDegraded = status && (status.status === 'degraded' || status.database === 'disconnected' || status.database_connected === false)

  return (
    <div className="flex items-center gap-2">
      <div
        className={`flex items-center gap-2 px-3 py-1.5 rounded-full text-xs font-mono transition-all border ${
          isConnected
            ? 'bg-emerald-950/40 border-emerald-500/30 text-emerald-400'
            : isDegraded
            ? 'bg-amber-950/40 border-amber-500/30 text-amber-400'
            : 'bg-rose-950/40 border-rose-500/30 text-rose-400'
        }`}
        title={error || (status?.detail ?? 'Connected to StreamForge API')}
      >
        <span className="relative flex h-2 w-2">
          {isConnected && (
            <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-emerald-400 opacity-75" />
          )}
          <span
            className={`relative inline-flex rounded-full h-2 w-2 ${
              isConnected ? 'bg-emerald-500' : isDegraded ? 'bg-amber-500' : 'bg-rose-500'
            }`}
          />
        </span>

        <span className="font-medium tracking-tight">
          {loading && !status
            ? 'Probing API...'
            : isConnected
            ? `PostgreSQL Connected${latencyMs !== null ? ` (${latencyMs}ms)` : ''}`
            : isDegraded
            ? 'Database Degraded'
            : 'API Offline'}
        </span>

        {isConnected && <CheckCircle2 className="w-3.5 h-3.5 text-emerald-400" />}
        {isDegraded && <AlertCircle className="w-3.5 h-3.5 text-amber-400" />}
        {!isConnected && !isDegraded && !loading && <WifiOff className="w-3.5 h-3.5 text-rose-400" />}
      </div>

      <button
        onClick={handleManualRefresh}
        disabled={loading}
        title="Refresh connection status"
        className="p-1.5 rounded-full text-[#A39E93] hover:text-white hover:bg-white/5 transition-colors border border-white/10"
      >
        <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin text-[#E7D7BE]' : ''}`} />
      </button>
    </div>
  )
}
