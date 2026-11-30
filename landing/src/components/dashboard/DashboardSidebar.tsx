import React from 'react'
import { motion } from 'framer-motion'
import { DASHBOARD_NAV_ITEMS, type DashboardSection } from './DashboardNavigation'
import { Database, Server, ShieldCheck, ArrowLeft } from 'lucide-react'

export interface DashboardSidebarProps {
  activeSection: DashboardSection
  onSelectSection: (section: DashboardSection) => void
  onBackToLanding: () => void
  className?: string
}

export const DashboardSidebar: React.FC<DashboardSidebarProps> = ({
  activeSection,
  onSelectSection,
  onBackToLanding,
  className = '',
}) => {
  return (
    <aside
      className={`w-64 bg-[#0E0E12] border-r border-white/[0.08] flex flex-col justify-between shrink-0 select-none z-20 ${className}`}
    >
      {/* 1. Header & Brand */}
      <div>
        <div className="p-5 border-b border-white/[0.08] flex items-center justify-between">
          <div className="flex items-center gap-3">
            {/* StreamForge 3D Hexagon Emblem */}
            <div className="w-8 h-8 rounded-xl bg-gradient-to-br from-[#E7D7BE] to-[#EA580C] p-[1px] shadow-lg shadow-[#EA580C]/20 flex items-center justify-center">
              <div className="w-full h-full bg-[#08080A] rounded-[11px] flex items-center justify-center">
                <span className="text-[#E7D7BE] font-bold text-xs tracking-tighter">SF</span>
              </div>
            </div>
            <div>
              <div className="font-bold text-sm tracking-tight text-[#F5F3EF] flex items-center gap-1.5">
                StreamForge
                <span className="text-[10px] px-1.5 py-0.5 rounded-full bg-[#E7D7BE]/10 text-[#E7D7BE] font-mono border border-[#E7D7BE]/20 font-medium">
                  Studio
                </span>
              </div>
              <div className="text-[11px] text-[#A39E93]">Real-Time Analytics</div>
            </div>
          </div>
        </div>

        {/* 2. Primary Navigation Sections */}
        <nav className="p-3 space-y-1">
          <div className="px-3 py-2 text-[10px] font-mono uppercase tracking-wider text-[#71717A] font-semibold">
            Analytics Console
          </div>
          {DASHBOARD_NAV_ITEMS.map((item) => {
            const Icon = item.icon
            const isActive = activeSection === item.id
            return (
              <button
                key={item.id}
                onClick={() => onSelectSection(item.id)}
                className={`relative w-full flex items-center justify-between px-3.5 py-2.5 rounded-xl text-xs font-medium transition-all ${
                  isActive
                    ? 'text-white font-semibold'
                    : 'text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.03]'
                }`}
              >
                {isActive && (
                  <motion.div
                    layoutId="activeSidebarNav"
                    className="absolute inset-0 bg-gradient-to-r from-[#E7D7BE]/15 via-white/[0.06] to-transparent rounded-xl border-l-2 border-[#E7D7BE]"
                    transition={{ type: 'spring', stiffness: 350, damping: 30 }}
                  />
                )}
                <div className="flex items-center gap-2.5 relative z-10">
                  <Icon
                    className={`w-4 h-4 transition-colors ${
                      isActive ? 'text-[#E7D7BE]' : 'text-[#71717A] group-hover:text-[#A39E93]'
                    }`}
                  />
                  <span>{item.label}</span>
                </div>
                {item.badge && (
                  <span className="relative z-10 text-[9px] px-1.5 py-0.5 rounded-full font-mono font-semibold bg-emerald-500/15 text-emerald-400 border border-emerald-500/30">
                    {item.badge}
                  </span>
                )}
              </button>
            )
          })}
        </nav>
      </div>

      {/* 3. Footer Environment Status & Back Button */}
      <div className="p-4 border-t border-white/[0.08] space-y-3 bg-[#08080A]/40">
        <div className="bg-[#14141A] rounded-xl p-3 border border-white/[0.05] space-y-2 text-[11px] font-mono">
          <div className="flex items-center justify-between text-[#A39E93]">
            <span className="flex items-center gap-1.5">
              <Database className="w-3.5 h-3.5 text-[#E7D7BE]" />
              Store
            </span>
            <span className="text-emerald-400 font-semibold flex items-center gap-1">
              <span className="w-1.5 h-1.5 rounded-full bg-emerald-400" />
              PostgreSQL 16
            </span>
          </div>

          <div className="flex items-center justify-between text-[#A39E93]">
            <span className="flex items-center gap-1.5">
              <Server className="w-3.5 h-3.5 text-[#EA580C]" />
              API
            </span>
            <span className="text-[#F5F3EF]">v1 (FastAPI)</span>
          </div>

          <div className="flex items-center justify-between text-[#A39E93]">
            <span className="flex items-center gap-1.5">
              <ShieldCheck className="w-3.5 h-3.5 text-blue-400" />
              Mode
            </span>
            <span className="text-blue-400">Read-Only</span>
          </div>
        </div>

        <button
          onClick={onBackToLanding}
          className="w-full flex items-center justify-center gap-2 px-3 py-2 text-xs text-[#A39E93] hover:text-white hover:bg-white/[0.05] rounded-xl transition-all border border-white/5 cursor-pointer"
        >
          <ArrowLeft className="w-3.5 h-3.5" />
          Back to Landing
        </button>
      </div>
    </aside>
  )
}
