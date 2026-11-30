import { useState, useEffect } from 'react'
import { BackgroundGradients } from './components/BackgroundGradients'
import { Navbar } from './components/Navbar'
import { Hero } from './components/Hero'
import { TechStack } from './components/TechStack'
import { ProblemSolution } from './components/ProblemSolution'
import { FeaturesGrid } from './components/FeaturesGrid'
import { HowItWorks } from './components/HowItWorks'
import { SystemArchitecture } from './components/SystemArchitecture'
import { ProductPreview } from './components/ProductPreview'
import { UseCasesAndReliability } from './components/UseCasesAndReliability'
import { DocsAndPricing } from './components/DocsAndPricing'
import { CtaBanner } from './components/CtaBanner'
import { Footer } from './components/Footer'
import { ArchitectureModal, GetStartedModal, ExploreModal } from './components/Modals'
import { DashboardLayout } from './components/dashboard/DashboardLayout'

export function App() {
  const [architectureModalOpen, setArchitectureModalOpen] = useState(false)
  const [getStartedModalOpen, setGetStartedModalOpen] = useState(false)
  const [exploreModalOpen, setExploreModalOpen] = useState(false)

  // Lightweight hash-based routing between landing page and live analytics dashboard
  const [currentView, setCurrentView] = useState<'landing' | 'dashboard'>(() => {
    return typeof window !== 'undefined' && window.location.hash.startsWith('#dashboard') ? 'dashboard' : 'landing'
  })

  useEffect(() => {
    const handleHashChange = () => {
      if (window.location.hash.startsWith('#dashboard')) {
        setCurrentView('dashboard')
      } else if (!window.location.hash || window.location.hash === '#' || window.location.hash === '') {
        setCurrentView('landing')
      }
    }
    window.addEventListener('hashchange', handleHashChange)
    return () => window.removeEventListener('hashchange', handleHashChange)
  }, [])

  const navigateToDashboard = () => {
    window.location.hash = 'dashboard'
    setCurrentView('dashboard')
    window.scrollTo({ top: 0, behavior: 'instant' })
  }

  const navigateToLanding = () => {
    window.location.hash = ''
    setCurrentView('landing')
    window.scrollTo({ top: 0, behavior: 'instant' })
  }

  // Live Analytics Dashboard View
  if (currentView === 'dashboard') {
    return <DashboardLayout onBackToLanding={navigateToLanding} />
  }

  return (
    <div className="relative min-h-screen bg-[#08080A] text-[#F5F3EF] overflow-x-hidden selection:bg-[#E7D7BE] selection:text-[#08080A] w-full">
      {/* Background Organic Ambient Warm Blobs */}
      <BackgroundGradients />

      {/* 1. Navigation Bar */}
      <Navbar
        onGetStartedClick={() => setGetStartedModalOpen(true)}
        onExploreClick={() => setExploreModalOpen(true)}
        onOpenDashboard={navigateToDashboard}
      />

      {/* Main Landing Page Flow */}
      <main className="flex flex-col w-full">
        {/* 2. Hero Section with Live 3D Particle Waveform & Telemetry */}
        <Hero
          onGetStartedClick={() => setGetStartedModalOpen(true)}
          onExploreClick={() => setExploreModalOpen(true)}
        />

        {/* 3. Technology Stack (7 modern technologies) */}
        <TechStack />

        {/* 4. Problem vs Solution Comparison */}
        <ProblemSolution />

        {/* 5. Complete 8-card Features Grid */}
        <FeaturesGrid />

        {/* 6. How It Works (From Event to Insight 4-stage flow) */}
        <HowItWorks />

        {/* 7. System Architecture (Event Sources -> StreamForge Pipeline) */}
        <SystemArchitecture
          onViewArchitecture={() => setArchitectureModalOpen(true)}
        />

        {/* 8. Interactive Product Preview & Live Recent Events Table */}
        <ProductPreview
          onViewDashboard={navigateToDashboard}
        />

        {/* 9. Real-World Use Cases & Built for Production Reliability */}
        <UseCasesAndReliability />

        {/* 10. Developer Friendly Docs & Transparent Pricing Tiers */}
        <DocsAndPricing
          onGetStarted={() => setGetStartedModalOpen(true)}
        />

        {/* 11. Pre-Footer Dark CTA Banner */}
        <CtaBanner
          onGetStarted={() => setGetStartedModalOpen(true)}
        />
      </main>

      {/* 12. Footer with Logo, Navigation Links, and Socials */}
      <Footer />

      {/* Interactive Modals */}
      <ArchitectureModal
        isOpen={architectureModalOpen}
        onClose={() => setArchitectureModalOpen(false)}
      />
      <GetStartedModal
        isOpen={getStartedModalOpen}
        onClose={() => setGetStartedModalOpen(false)}
      />
      <ExploreModal
        isOpen={exploreModalOpen}
        onClose={() => setExploreModalOpen(false)}
      />
    </div>
  )
}

export default App
