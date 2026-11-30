import React from 'react'
import { motion } from 'framer-motion'
import type { LucideIcon } from 'lucide-react'
import { TrendingUp, TrendingDown, Minus, AlertTriangle } from 'lucide-react'

// ─── Trend indicator ────────────────────────────────────────────────────────

type TrendDirection = 'up' | 'down' | 'neutral'

interface TrendBadgeProps {
  direction: TrendDirection
  label?: string
}

const TrendBadge: React.FC<TrendBadgeProps> = ({ direction, label }) => {
  if (direction === 'up') {
    return (
      <span className="inline-flex items-center gap-1 text-[10px] font-semibold text-emerald-400">
        <TrendingUp className="w-3 h-3" />
        {label ?? 'Up'}
      </span>
    )
  }
  if (direction === 'down') {
    return (
      <span className="inline-flex items-center gap-1 text-[10px] font-semibold text-rose-400">
        <TrendingDown className="w-3 h-3" />
        {label ?? 'Down'}
      </span>
    )
  }
  return (
    <span className="inline-flex items-center gap-1 text-[10px] font-semibold text-[#71717A]">
      <Minus className="w-3 h-3" />
      {label ?? 'Stable'}
    </span>
  )
}

// ─── Skeleton ────────────────────────────────────────────────────────────────

export const KpiCardSkeleton: React.FC<{ label: string; icon: LucideIcon; accentClass: string }> = ({
  label,
  icon: Icon,
  accentClass,
}) => (
  <div className="bg-[#0E0E12] rounded-2xl p-5 border border-white/[0.08] shadow-lg animate-pulse">
    <div className="flex items-center justify-between mb-3">
      <span className="text-xs font-medium text-[#A39E93]">{label}</span>
      <div className="w-8 h-8 rounded-lg bg-white/[0.03] border border-white/[0.06] flex items-center justify-center">
        <Icon className={`w-4 h-4 ${accentClass} opacity-40`} />
      </div>
    </div>
    <div className="h-7 w-32 bg-white/[0.06] rounded-lg mb-3" />
    <div className="h-3 w-20 bg-white/[0.04] rounded" />
  </div>
)

// ─── Error Card ──────────────────────────────────────────────────────────────

export const KpiCardError: React.FC<{ label: string; icon: LucideIcon }> = ({ label, icon: Icon }) => (
  <div className="bg-[#0E0E12] rounded-2xl p-5 border border-rose-500/20 shadow-lg">
    <div className="flex items-center justify-between mb-3">
      <span className="text-xs font-medium text-[#A39E93]">{label}</span>
      <div className="w-8 h-8 rounded-lg bg-rose-500/5 border border-rose-500/20 flex items-center justify-center">
        <Icon className="w-4 h-4 text-rose-400 opacity-60" />
      </div>
    </div>
    <div className="flex items-center gap-1.5 text-xs text-rose-400 mb-2">
      <AlertTriangle className="w-3.5 h-3.5 flex-shrink-0" />
      <span>Unavailable</span>
    </div>
    <div className="text-[10px] text-[#71717A] font-mono">API unreachable</div>
  </div>
)

// ─── Live KPI Card ───────────────────────────────────────────────────────────

export interface KpiCardProps {
  label: string
  value: string
  subtext?: string
  icon: LucideIcon
  accentClass: string
  borderAccentClass?: string
  trend?: TrendDirection
  trendLabel?: string
  badge?: React.ReactNode
  delay?: number
}

export const KpiCard: React.FC<KpiCardProps> = ({
  label,
  value,
  subtext,
  icon: Icon,
  accentClass,
  borderAccentClass,
  trend,
  trendLabel,
  badge,
  delay = 0,
}) => (
  <motion.div
    initial={{ opacity: 0, y: 12 }}
    animate={{ opacity: 1, y: 0 }}
    transition={{ duration: 0.35, delay, ease: 'easeOut' }}
    className={`bg-[#0E0E12] rounded-2xl p-5 border shadow-lg group hover:border-white/20 transition-all duration-200 relative overflow-hidden ${
      borderAccentClass ?? 'border-white/[0.08]'
    }`}
  >
    {/* Subtle radial glow behind the icon */}
    <div className="absolute top-0 right-0 w-24 h-24 bg-radial-[at_80%_20%] from-white/[0.015] to-transparent pointer-events-none" />

    {/* Header Row */}
    <div className="flex items-center justify-between mb-3 relative z-10">
      <span className="text-xs font-medium text-[#A39E93] leading-tight pr-2">{label}</span>
      <div className={`w-8 h-8 rounded-lg flex-shrink-0 flex items-center justify-center bg-white/[0.03] border border-white/[0.06] group-hover:border-white/[0.12] transition-colors`}>
        <Icon className={`w-4 h-4 ${accentClass}`} />
      </div>
    </div>

    {/* Primary Value */}
    <div className="relative z-10 mb-1">
      <span className={`text-2xl sm:text-3xl font-bold font-mono tracking-tight ${accentClass}`}>
        {value}
      </span>
    </div>

    {/* Footer Row */}
    <div className="flex items-center justify-between pt-2 border-t border-white/[0.05] relative z-10 mt-2">
      <div className="text-[10px] font-mono text-[#71717A] truncate pr-2">
        {subtext ?? 'Sourced from PostgreSQL'}
      </div>
      <div className="flex items-center gap-2 flex-shrink-0">
        {badge}
        {trend !== undefined && (
          <TrendBadge direction={trend} label={trendLabel} />
        )}
      </div>
    </div>
  </motion.div>
)
