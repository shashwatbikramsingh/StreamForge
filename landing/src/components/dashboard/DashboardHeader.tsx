import React from 'react'
import { ConnectionStatus } from './ConnectionStatus'
import type { DashboardSection } from './DashboardNavigation'
import { Menu, ArrowUpRight, Clock, LogOut } from 'lucide-react'

export interface DashboardHeaderProps {
  activeSection: DashboardSection
  onToggleMobileMenu: () => void
  onBackToLanding: () => void
  onRefresh?: () => void
  onLogout?: () => void
  sessionLabel?: string | null
}

const SECTION_DESCRIPTIONS: Record<DashboardSection, { title: string; subtitle: string }> = {
  overview: {
    title: 'Platform Overview',
    subtitle: 'High-level event throughput, ride cohort outcomes, and financial metrics.',
  },
  events: {
    title: 'Streaming Event Feed',
    subtitle: 'Processed append-only event stream with ingestion latency and Kafka coordinates.',
  },
  rides: {
    title: 'Ride Analytics & Cohorts',
    subtitle: 'Monotonic ride lifecycle distribution and cancellation rate cohorts.',
  },
  routes: {
    title: 'Geographic Route Intelligence',
    subtitle: 'Top urban routes ranked by ride volume across Bengaluru zones.',
  },
  pipeline: {
    title: 'Pipeline Health & Telemetry',
    subtitle: 'Operational counter totals, DLQ event counts, and latency percentiles.',
  },
}

export const DashboardHeader: React.FC<DashboardHeaderProps> = ({
  activeSection,
  onToggleMobileMenu,
  onBackToLanding,
  onRefresh,
  onLogout,
  sessionLabel,
}) => {
  const current = SECTION_DESCRIPTIONS[activeSection]

  return (
    <header className="h-20 bg-[#0E0E12]/90 backdrop-blur-xl border-b border-white/[0.08] px-4 sm:px-8 flex items-center justify-between shrink-0 z-10 sticky top-0">
      {/* 1. Left Section Title & Mobile Toggle */}
      <div className="flex items-center gap-4">
        <button
          onClick={onToggleMobileMenu}
          aria-label="Toggle mobile menu"
          className="lg:hidden p-2 rounded-xl text-[#A39E93] hover:text-white hover:bg-white/5 border border-white/10"
        >
          <Menu className="w-5 h-5" />
        </button>

        <div>
          <h1 className="text-base sm:text-lg font-bold text-[#F5F3EF] tracking-tight">
            {current.title}
          </h1>
          <p className="text-[11px] text-[#A39E93] hidden sm:block">
            {current.subtitle}
          </p>
        </div>
      </div>

      {/* 2. Right Actions & Indicators */}
      <div className="flex items-center gap-3">
        {/* Time Window Basis Badge */}
        <div className="hidden md:flex items-center gap-1.5 px-3 py-1.5 rounded-full bg-white/[0.03] border border-white/[0.07] text-[11px] font-mono text-[#D4CEBF]">
          <Clock className="w-3.5 h-3.5 text-[#E7D7BE]" />
          <span>UTC [from, to)</span>
        </div>

        {/* Live Backend Connection Status Indicator */}
        <ConnectionStatus onRefresh={onRefresh} />

        {/* Authenticated Session Sign Out */}
        {onLogout && (
          <button
            onClick={onLogout}
            title={sessionLabel ? `Signed in as ${sessionLabel}` : 'Sign out'}
            className="hidden sm:flex items-center gap-1.5 px-3 py-1.5 rounded-xl bg-white/[0.04] hover:bg-rose-500/10 text-xs font-medium text-[#D4CEBF] hover:text-rose-300 border border-white/10 transition-colors"
          >
            <LogOut className="w-3.5 h-3.5" />
            <span>Sign Out</span>
          </button>
        )}

        {/* Landing Page Link Button */}
        <button
          onClick={onBackToLanding}
          className="hidden sm:flex items-center gap-1.5 px-3 py-1.5 rounded-xl bg-white/[0.04] hover:bg-white/[0.08] text-xs font-medium text-[#F5F3EF] border border-white/10 transition-colors"
        >
          Landing Page
          <ArrowUpRight className="w-3.5 h-3.5 text-[#E7D7BE]" />
        </button>
      </div>
    </header>
  )
}
