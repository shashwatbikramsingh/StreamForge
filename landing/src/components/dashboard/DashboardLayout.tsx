import React, { useState, useEffect } from 'react'
import { Lock, ArrowLeft } from 'lucide-react'
import { apiClient, ApiClientError } from '../../api/client'
import type { SessionStatus } from '../../api/types'
import { DashboardSidebar } from './DashboardSidebar'
import { DashboardHeader } from './DashboardHeader'
import { DashboardContent } from './DashboardContent'
import type { DashboardSection } from './DashboardNavigation'

export interface DashboardLayoutProps {
  onBackToLanding: () => void
  initialSection?: DashboardSection
}

export const DashboardLayout: React.FC<DashboardLayoutProps> = ({
  onBackToLanding,
  initialSection = 'overview',
}) => {
  const [activeSection, setActiveSection] = useState<DashboardSection>(() => {
    if (typeof window !== 'undefined' && window.location.hash.startsWith('#dashboard/')) {
      const part = window.location.hash.replace('#dashboard/', '').split('/')[0] as DashboardSection
      if (['overview', 'events', 'rides', 'routes', 'pipeline'].includes(part)) {
        return part
      }
    }
    return initialSection
  })
  const [mobileMenuOpen, setMobileMenuOpen] = useState<boolean>(false)
  const [session, setSession] = useState<SessionStatus | null>(null)
  const [username, setUsername] = useState<string>('')
  const [password, setPassword] = useState<string>('')
  const [authError, setAuthError] = useState<string | null>(null)
  const [submitting, setSubmitting] = useState<boolean>(false)

  useEffect(() => {
    let active = true
    const probeSession = async () => {
      try {
        const res = await apiClient.getSessionStatus({ timeoutMs: 3000 })
        if (active) setSession(res)
      } catch {
        // Leave session null when API is offline or legacy endpoint returns 404
      }
    }
    void probeSession()
    return () => {
      active = false
    }
  }, [])

  const handleLogin = async (e: React.FormEvent) => {
    e.preventDefault()
    setSubmitting(true)
    setAuthError(null)
    try {
      const res = await apiClient.login(username.trim(), password)
      setSession(res)
      setPassword('')
    } catch (err: unknown) {
      const msg =
        err instanceof ApiClientError
          ? err.message
          : err instanceof Error
          ? err.message
          : 'Authentication failed'
      setAuthError(msg)
    } finally {
      setSubmitting(false)
    }
  }

  const handleLogout = async () => {
    try {
      const res = await apiClient.logout()
      setSession(res)
    } catch {
      setSession((prev) => (prev ? { ...prev, authenticated: false, subject: null, role: null, scopes: [] } : null))
    }
  }

  const handleSelectSection = (section: DashboardSection) => {
    setActiveSection(section)
    if (typeof window !== 'undefined') {
      window.location.hash = section === 'overview' ? 'dashboard' : `dashboard/${section}`
    }
    setMobileMenuOpen(false)
  }

  if (session?.auth_enabled && !session.authenticated) {
    return (
      <div className="min-h-screen bg-[#08080A] text-[#F5F3EF] flex items-center justify-center px-4">
        <div className="w-full max-w-md rounded-2xl bg-[#0E0E12] border border-white/[0.08] p-8 shadow-2xl space-y-6">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-3">
              <div className="p-2.5 rounded-xl bg-[#EA580C]/15 border border-[#EA580C]/30 text-[#EA580C]">
                <Lock className="w-5 h-5" />
              </div>
              <div>
                <h1 className="text-lg font-bold tracking-tight">Operator Sign-In</h1>
                <p className="text-xs text-[#A39E93]">StreamForge Analytics Studio</p>
              </div>
            </div>
            <button
              type="button"
              onClick={onBackToLanding}
              className="flex items-center gap-1 text-xs text-[#A39E93] hover:text-[#F5F3EF]"
            >
              <ArrowLeft className="w-3.5 h-3.5" />
              Back
            </button>
          </div>

          {authError && (
            <div className="p-3 rounded-xl bg-rose-500/10 border border-rose-500/30 text-rose-300 text-xs font-mono">
              {authError}
            </div>
          )}

          <form onSubmit={handleLogin} className="space-y-4">
            <div>
              <label className="block text-xs font-medium text-[#D4CEBF] mb-1.5" htmlFor="sf-username">
                Operator Username
              </label>
              <input
                id="sf-username"
                type="text"
                autoComplete="username"
                required
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                className="w-full px-3.5 py-2.5 rounded-xl bg-[#08080A] border border-white/10 text-sm text-[#F5F3EF] focus:outline-none focus:border-[#E7D7BE]/60"
              />
            </div>

            <div>
              <label className="block text-xs font-medium text-[#D4CEBF] mb-1.5" htmlFor="sf-password">
                Password
              </label>
              <input
                id="sf-password"
                type="password"
                autoComplete="current-password"
                required
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                className="w-full px-3.5 py-2.5 rounded-xl bg-[#08080A] border border-white/10 text-sm text-[#F5F3EF] focus:outline-none focus:border-[#E7D7BE]/60"
              />
            </div>

            <button
              type="submit"
              disabled={submitting}
              className="w-full py-2.5 rounded-xl bg-[#EA580C] hover:bg-[#C2410C] text-white text-sm font-semibold transition-colors disabled:opacity-50"
            >
              {submitting ? 'Authenticating...' : 'Sign In'}
            </button>
          </form>

          <p className="text-[11px] text-[#7A756D] leading-relaxed">
            Authenticated sessions use server-issued HttpOnly cookies. No credentials are stored in browser bundles.
          </p>
        </div>
      </div>
    )
  }

  return (
    <div className="relative min-h-screen bg-[#08080A] text-[#F5F3EF] flex flex-col w-full selection:bg-[#E7D7BE] selection:text-[#08080A]">
      {/* Background Ambience */}
      <div className="fixed inset-0 bg-radial-[at_50%_0%] from-[#E7D7BE]/[0.03] via-transparent to-transparent pointer-events-none -z-10" />

      <div className="flex flex-1 h-screen overflow-hidden">
        {/* Desktop Sidebar */}
        <DashboardSidebar
          activeSection={activeSection}
          onSelectSection={handleSelectSection}
          onBackToLanding={onBackToLanding}
          className="hidden lg:flex"
        />

        {/* Mobile Sidebar Overlay Drawer */}
        {mobileMenuOpen && (
          <div className="fixed inset-0 z-50 lg:hidden flex">
            <div
              className="fixed inset-0 bg-black/80 backdrop-blur-sm"
              onClick={() => setMobileMenuOpen(false)}
            />
            <DashboardSidebar
              activeSection={activeSection}
              onSelectSection={handleSelectSection}
              onBackToLanding={onBackToLanding}
              className="relative z-10 w-72"
            />
          </div>
        )}

        {/* Main Application Area */}
        <div className="flex-1 flex flex-col min-w-0 overflow-hidden">
          <DashboardHeader
            activeSection={activeSection}
            onToggleMobileMenu={() => setMobileMenuOpen((prev) => !prev)}
            onBackToLanding={onBackToLanding}
            onLogout={session?.auth_enabled && session.authenticated ? handleLogout : undefined}
            sessionLabel={session?.subject ?? null}
          />

          <DashboardContent
            activeSection={activeSection}
            onNavigateSection={handleSelectSection}
          />
        </div>
      </div>
    </div>
  )
}

export default DashboardLayout
