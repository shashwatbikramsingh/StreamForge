import React from 'react'
import { motion } from 'framer-motion'
import type { DashboardSection } from './DashboardNavigation'
import { OverviewSection } from './OverviewSection'
import { TopRoutesTable } from './TopRoutesTable'
import { PipelineHealth } from './PipelineHealth'
import { LiveEventFeed } from './LiveEventFeed'
import {
  BarChart3,
} from 'lucide-react'

export interface DashboardContentProps {
  activeSection: DashboardSection
  onNavigateSection: (section: DashboardSection) => void
}

export const DashboardContent: React.FC<DashboardContentProps> = ({
  activeSection,
  onNavigateSection,
}) => {
  return (
    <main className="flex-1 overflow-y-auto p-4 sm:p-8 space-y-6 max-w-7xl w-full mx-auto">
      {/* 1. Overview Section — M3: Live KPI Cards */}
      {activeSection === 'overview' && (
        <OverviewSection onNavigateSection={onNavigateSection} />
      )}

      {/* 2. Events Feed — M6: Live Streaming Event Explorer */}
      {activeSection === 'events' && (
        <motion.div
          key="events"
          initial={{ opacity: 0, y: 10 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          transition={{ duration: 0.3 }}
          className="space-y-6"
        >
          <LiveEventFeed />
        </motion.div>
      )}

      {/* 3. Ride Analytics Shell */}
      {activeSection === 'rides' && (
        <motion.div
          key="rides"
          initial={{ opacity: 0, y: 10 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          transition={{ duration: 0.3 }}
          className="bg-[#0E0E12] rounded-2xl p-6 border border-white/[0.08] space-y-4 shadow-xl"
        >
          <div className="flex items-center justify-between pb-4 border-b border-white/[0.08]">
            <div>
              <h3 className="text-base font-bold text-[#F5F3EF]">Ride Cohort Performance & States</h3>
              <p className="text-xs text-[#A39E93]">
                Monotonic state progression ranks (Requested $\to$ Accepted $\to$ Started $\to$ Terminal)
              </p>
            </div>
            <span className="text-xs font-mono px-2.5 py-1 rounded-full bg-blue-500/10 text-blue-400 border border-blue-500/20">
              Milestone 4
            </span>
          </div>

          <div className="rounded-xl border border-dashed border-white/10 p-12 text-center text-[#71717A] flex flex-col items-center justify-center">
            <BarChart3 className="w-10 h-10 text-white/20 mb-3" />
            <h4 className="text-sm font-semibold text-[#F5F3EF]">Ride Cohort Analytics Shell Initialized</h4>
            <p className="text-xs text-[#A39E93] max-w-md mt-1">
              Visualizes cancellation rates, active ride projections, and fare distribution cohorts in Milestone 4.
            </p>
          </div>
        </motion.div>
      )}

      {/* 4. Routes Section — M5A: Top Routes Leaderboard */}
      {activeSection === 'routes' && (
        <motion.div
          key="routes"
          initial={{ opacity: 0, y: 10 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          transition={{ duration: 0.3 }}
          className="space-y-6"
        >
          <TopRoutesTable initialLimit={20} />
        </motion.div>
      )}

      {/* 5. Pipeline Health Section — M5B: Operational Telemetry */}
      {activeSection === 'pipeline' && (
        <motion.div
          key="pipeline"
          initial={{ opacity: 0, y: 10 }}
          animate={{ opacity: 1, y: 0 }}
          exit={{ opacity: 0, y: -10 }}
          transition={{ duration: 0.3 }}
          className="space-y-6"
        >
          <PipelineHealth />
        </motion.div>
      )}
    </main>
  )
}
