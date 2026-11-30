import React, { useState } from 'react'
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

  const handleSelectSection = (section: DashboardSection) => {
    setActiveSection(section)
    if (typeof window !== 'undefined') {
      window.location.hash = section === 'overview' ? 'dashboard' : `dashboard/${section}`
    }
    setMobileMenuOpen(false)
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
