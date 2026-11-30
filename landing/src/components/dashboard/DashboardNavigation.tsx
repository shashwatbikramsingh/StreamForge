import React from 'react'
import {
  LayoutDashboard,
  Activity,
  BarChart3,
  MapPin,
  GitBranch,
} from 'lucide-react'

export type DashboardSection = 'overview' | 'events' | 'rides' | 'routes' | 'pipeline'

export interface NavItemConfig {
  id: DashboardSection
  label: string
  icon: React.ComponentType<{ className?: string }>
  badge?: string
}

export const DASHBOARD_NAV_ITEMS: NavItemConfig[] = [
  { id: 'overview', label: 'Overview', icon: LayoutDashboard },
  { id: 'events', label: 'Events', icon: Activity, badge: 'Live' },
  { id: 'rides', label: 'Ride Analytics', icon: BarChart3 },
  { id: 'routes', label: 'Routes', icon: MapPin },
  { id: 'pipeline', label: 'Pipeline Health', icon: GitBranch },
]
