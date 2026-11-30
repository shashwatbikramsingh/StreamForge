/**
 * EventDetailModal — Milestone 6E
 * Dedicated inspection modal for deep-diving into individual Kafka-ingested event records.
 * Displays derived pipeline telemetry, Kafka source metadata, and syntax-formatted raw JSON payload.
 * Obsidian Noir & Champagne Gold luxury styling.
 */
import React, { useState, useEffect, useCallback } from 'react'
import { motion, AnimatePresence } from 'framer-motion'
import {
  X,
  Copy,
  Check,
  Clock,
  Layers,
  Activity,
  FileCode,
  MapPin,
  IndianRupee,
  Terminal,
} from 'lucide-react'
import type { RecentEventRecord } from '../../api/types'

export interface EventDetailModalProps {
  event: RecentEventRecord | null
  isOpen: boolean
  onClose: () => void
}

/**
 * Return color tokens for event types
 */
function getEventTypeBadge(type: string): { label: string; className: string } {
  switch (type) {
    case 'ride.requested':
      return {
        label: 'ride.requested',
        className: 'bg-sky-500/10 text-sky-400 border-sky-500/20',
      }
    case 'ride.accepted':
      return {
        label: 'ride.accepted',
        className: 'bg-indigo-500/10 text-indigo-400 border-indigo-500/20',
      }
    case 'ride.started':
      return {
        label: 'ride.started',
        className: 'bg-amber-500/10 text-amber-400 border-amber-500/20',
      }
    case 'ride.completed':
      return {
        label: 'ride.completed',
        className: 'bg-emerald-500/10 text-emerald-400 border-emerald-500/20',
      }
    case 'ride.cancelled':
      return {
        label: 'ride.cancelled',
        className: 'bg-rose-500/10 text-rose-400 border-rose-500/20',
      }
    default:
      return {
        label: type || 'unknown',
        className: 'bg-zinc-500/10 text-zinc-300 border-zinc-500/20',
      }
  }
}

export const EventDetailModal: React.FC<EventDetailModalProps> = ({
  event,
  isOpen,
  onClose,
}) => {
  const [copiedField, setCopiedField] = useState<string | null>(null)

  // Close on Escape key press
  useEffect(() => {
    if (!isOpen) return

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        onClose()
      }
    }

    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [isOpen, onClose])

  // Prevent background scrolling while modal is open
  useEffect(() => {
    if (isOpen) {
      document.body.style.overflow = 'hidden'
    } else {
      document.body.style.overflow = 'unset'
    }
    return () => {
      document.body.style.overflow = 'unset'
    }
  }, [isOpen])

  const copyToClipboard = useCallback((text: string, fieldName: string) => {
    void navigator.clipboard.writeText(text)
    setCopiedField(fieldName)
    setTimeout(() => {
      setCopiedField(null)
    }, 2000)
  }, [])

  if (!isOpen || !event) return null

  const typeBadge = getEventTypeBadge(event.event_type)
  const payloadFormatted =
    event.payload && Object.keys(event.payload).length > 0
      ? JSON.stringify(event.payload, null, 2)
      : null

  // Resolve corridor if available in payload or top-level
  const pickupCity =
    event.pickup_city ||
    (event.payload?.pickup_city ? String(event.payload.pickup_city) : null)
  const dropoffCity =
    event.dropoff_city ||
    (event.payload?.dropoff_city ? String(event.payload.dropoff_city) : null)
  const fareAmount =
    event.fare_amount !== undefined
      ? event.fare_amount
      : event.payload?.fare_amount
      ? Number(event.payload.fare_amount)
      : null

  return (
    <AnimatePresence>
      <div
        className="fixed inset-0 z-50 flex items-center justify-center p-4 sm:p-6"
        role="dialog"
        aria-modal="true"
        aria-labelledby="event-modal-title"
      >
        {/* Backdrop */}
        <motion.div
          initial={{ opacity: 0 }}
          animate={{ opacity: 1 }}
          exit={{ opacity: 0 }}
          transition={{ duration: 0.2 }}
          onClick={onClose}
          className="fixed inset-0 bg-[#08080A]/85 backdrop-blur-sm"
        />

        {/* Modal Window */}
        <motion.div
          initial={{ opacity: 0, scale: 0.96, y: 12 }}
          animate={{ opacity: 1, scale: 1, y: 0 }}
          exit={{ opacity: 0, scale: 0.96, y: 12 }}
          transition={{ duration: 0.25, ease: 'easeOut' }}
          className="relative z-10 w-full max-w-3xl max-h-[90vh] bg-[#0E0E12] border border-white/[0.12] rounded-2xl shadow-2xl flex flex-col overflow-hidden text-[#F5F3EF]"
        >
          {/* Subtle gold accent light */}
          <div className="absolute top-0 right-0 w-96 h-36 bg-gradient-to-bl from-[#E7D7BE]/5 via-transparent to-transparent pointer-events-none" />

          {/* Modal Header */}
          <div className="flex items-center justify-between p-6 pb-4 border-b border-white/[0.08] relative z-10">
            <div className="flex items-center gap-3">
              <div className="w-9 h-9 rounded-xl bg-white/[0.04] border border-white/[0.08] flex items-center justify-center">
                <Terminal className="w-4 h-4 text-[#E7D7BE]" />
              </div>
              <div>
                <div className="flex items-center gap-2">
                  <h3 id="event-modal-title" className="text-base font-bold text-[#F5F3EF]">
                    Event Inspector
                  </h3>
                  <span
                    className={`inline-flex items-center px-2 py-0.5 rounded-full text-xs font-mono font-medium border ${typeBadge.className}`}
                  >
                    {typeBadge.label}
                  </span>
                </div>
                <p className="text-xs text-[#A39E93] mt-0.5">
                  StreamForge KRaft Ingestion & Processed Event Audit
                </p>
              </div>
            </div>

            <button
              onClick={onClose}
              className="p-2 rounded-xl text-[#A39E93] hover:text-[#F5F3EF] hover:bg-white/[0.06] border border-transparent hover:border-white/[0.08] transition-all"
              aria-label="Close modal"
            >
              <X className="w-5 h-5" />
            </button>
          </div>

          {/* Modal Scrollable Body */}
          <div className="flex-1 overflow-y-auto p-6 space-y-6 text-xs relative z-10">
            {/* 1. Core Identifiers Grid */}
            <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
              {/* Event ID Card */}
              <div className="p-3.5 rounded-xl bg-white/[0.02] border border-white/[0.06] flex items-center justify-between gap-2">
                <div className="min-w-0">
                  <span className="text-[10px] uppercase font-mono text-[#71717A] block">
                    Event ID
                  </span>
                  <span className="font-mono text-[#F5F3EF] font-semibold truncate block">
                    {event.event_id}
                  </span>
                </div>
                <button
                  onClick={() => copyToClipboard(event.event_id, 'event_id')}
                  className="p-1.5 rounded-lg bg-white/[0.03] hover:bg-white/[0.08] text-[#A39E93] hover:text-[#F5F3EF] border border-white/[0.06] transition-all flex-shrink-0"
                  title="Copy Event ID"
                >
                  {copiedField === 'event_id' ? (
                    <Check className="w-3.5 h-3.5 text-emerald-400" />
                  ) : (
                    <Copy className="w-3.5 h-3.5" />
                  )}
                </button>
              </div>

              {/* Ride ID Card */}
              <div className="p-3.5 rounded-xl bg-white/[0.02] border border-white/[0.06] flex items-center justify-between gap-2">
                <div className="min-w-0">
                  <span className="text-[10px] uppercase font-mono text-[#71717A] block">
                    Ride ID
                  </span>
                  <span className="font-mono text-[#E7D7BE] font-semibold truncate block">
                    {event.ride_id}
                  </span>
                </div>
                <button
                  onClick={() => copyToClipboard(event.ride_id, 'ride_id')}
                  className="p-1.5 rounded-lg bg-white/[0.03] hover:bg-white/[0.08] text-[#A39E93] hover:text-[#F5F3EF] border border-white/[0.06] transition-all flex-shrink-0"
                  title="Copy Ride ID"
                >
                  {copiedField === 'ride_id' ? (
                    <Check className="w-3.5 h-3.5 text-emerald-400" />
                  ) : (
                    <Copy className="w-3.5 h-3.5" />
                  )}
                </button>
              </div>
            </div>

            {/* 2. Streaming Telemetry & Kafka Metadata Grid */}
            <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
              {/* Latency */}
              <div className="p-3 rounded-xl bg-white/[0.02] border border-white/[0.06]">
                <div className="flex items-center gap-1.5 text-[#71717A] mb-1">
                  <Activity className="w-3 h-3 text-[#E7D7BE]" />
                  <span className="text-[10px] uppercase font-mono">Ingestion Latency</span>
                </div>
                <div className="font-mono font-bold text-sm">
                  {event.ingestion_latency_ms != null ? (
                    <span
                      className={
                        event.ingestion_latency_ms < 15
                          ? 'text-emerald-400'
                          : event.ingestion_latency_ms < 50
                          ? 'text-[#E7D7BE]'
                          : 'text-amber-400'
                      }
                    >
                      {event.ingestion_latency_ms.toFixed(2)} ms
                    </span>
                  ) : (
                    <span className="text-[#71717A]">N/A</span>
                  )}
                </div>
              </div>

              {/* Source Partition */}
              <div className="p-3 rounded-xl bg-white/[0.02] border border-white/[0.06]">
                <div className="flex items-center gap-1.5 text-[#71717A] mb-1">
                  <Layers className="w-3 h-3 text-[#EA580C]" />
                  <span className="text-[10px] uppercase font-mono">Partition</span>
                </div>
                <div className="font-mono font-bold text-sm text-[#F5F3EF]">
                  {event.source_partition != null
                    ? typeof event.source_partition === 'number'
                      ? `Partition #${event.source_partition}`
                      : event.source_partition
                    : event.partition || 'N/A'}
                </div>
              </div>

              {/* Source Offset */}
              <div className="p-3 rounded-xl bg-white/[0.02] border border-white/[0.06]">
                <div className="flex items-center gap-1.5 text-[#71717A] mb-1">
                  <FileCode className="w-3 h-3 text-sky-400" />
                  <span className="text-[10px] uppercase font-mono">Kafka Offset</span>
                </div>
                <div className="font-mono font-bold text-sm text-[#F5F3EF]">
                  {event.source_offset != null ? `#${event.source_offset}` : 'N/A'}
                </div>
              </div>

              {/* Dedup Hash or Status */}
              <div className="p-3 rounded-xl bg-white/[0.02] border border-white/[0.06]">
                <div className="flex items-center gap-1.5 text-[#71717A] mb-1">
                  <Clock className="w-3 h-3 text-purple-400" />
                  <span className="text-[10px] uppercase font-mono">Pipeline Status</span>
                </div>
                <div className="font-mono font-bold text-sm text-emerald-400">
                  {event.status || 'Processed'}
                </div>
              </div>
            </div>

            {/* 3. Timestamps & Ingestion Pipeline Trail */}
            <div className="p-4 rounded-xl bg-white/[0.02] border border-white/[0.06] space-y-2.5">
              <span className="text-[10px] uppercase font-mono text-[#71717A] block">
                Lifecycle Timestamps (UTC)
              </span>

              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 font-mono">
                <div>
                  <span className="text-[10px] text-[#71717A] block">1. Occurred At</span>
                  <span className="text-[#F5F3EF] font-semibold break-all">
                    {event.occurred_at}
                  </span>
                </div>

                <div>
                  <span className="text-[10px] text-[#71717A] block">2. Produced At</span>
                  <span className="text-[#A39E93] break-all">
                    {event.produced_at || 'Pre-KRaft / direct'}
                  </span>
                </div>

                <div>
                  <span className="text-[10px] text-[#71717A] block">3. Ingested At</span>
                  <span className="text-[#A39E93] break-all">
                    {event.ingested_at || 'Recorded in DB'}
                  </span>
                </div>
              </div>
            </div>

            {/* 4. Bangalore Corridor & Fare (if present) */}
            {(pickupCity || dropoffCity || fareAmount != null) && (
              <div className="p-4 rounded-xl bg-white/[0.02] border border-white/[0.06] flex flex-wrap items-center justify-between gap-4">
                {pickupCity && dropoffCity && (
                  <div className="flex items-center gap-2">
                    <span className="text-[10px] uppercase font-mono text-[#71717A]">Corridor:</span>
                    <div className="flex items-center gap-1.5 font-semibold text-[#F5F3EF]">
                      <MapPin className="w-3 h-3 text-[#E7D7BE]" />
                      <span>{pickupCity}</span>
                      <span className="text-[#71717A]">→</span>
                      <MapPin className="w-3 h-3 text-[#EA580C]" />
                      <span>{dropoffCity}</span>
                    </div>
                  </div>
                )}

                {fareAmount != null && (
                  <div className="flex items-center gap-1.5 font-mono">
                    <span className="text-[10px] uppercase text-[#71717A]">Fare Amount:</span>
                    <span className="font-bold text-emerald-400 flex items-center">
                      <IndianRupee className="w-3 h-3 inline" />
                      {fareAmount.toFixed(2)}
                    </span>
                  </div>
                )}
              </div>
            )}

            {/* 5. Raw JSON Payload Inspector */}
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-2">
                  <FileCode className="w-3.5 h-3.5 text-[#E7D7BE]" />
                  <span className="text-xs font-bold text-[#F5F3EF]">
                    Original Event Payload JSON
                  </span>
                  <span className="text-[10px] font-mono text-[#71717A]">
                    (Immutable record in PostgreSQL)
                  </span>
                </div>

                {payloadFormatted && (
                  <button
                    onClick={() => copyToClipboard(payloadFormatted, 'payload')}
                    className="flex items-center gap-1 px-2.5 py-1 rounded-lg bg-white/[0.04] hover:bg-white/[0.08] border border-white/[0.08] text-[#A39E93] hover:text-[#F5F3EF] font-mono text-[11px] transition-all"
                  >
                    {copiedField === 'payload' ? (
                      <>
                        <Check className="w-3 h-3 text-emerald-400" />
                        <span className="text-emerald-400">Copied</span>
                      </>
                    ) : (
                      <>
                        <Copy className="w-3 h-3" />
                        <span>Copy JSON</span>
                      </>
                    )}
                  </button>
                )}
              </div>

              {payloadFormatted ? (
                <div className="relative rounded-xl bg-[#08080A] border border-white/[0.08] p-4 font-mono text-[11px] text-[#E7D7BE] overflow-x-auto max-h-64 leading-relaxed scrollbar-thin">
                  <pre>{payloadFormatted}</pre>
                </div>
              ) : (
                <div className="p-4 rounded-xl bg-[#08080A] border border-dashed border-white/[0.08] text-center text-[#71717A] font-mono text-xs">
                  No additional payload attributes provided in event record.
                </div>
              )}
            </div>
          </div>

          {/* Modal Footer */}
          <div className="p-4 px-6 border-t border-white/[0.08] bg-white/[0.01] flex items-center justify-between text-xs relative z-10">
            <span className="text-[11px] font-mono text-[#71717A]">
              Press <kbd className="px-1.5 py-0.5 rounded bg-white/[0.06] border border-white/10 text-white/80">Esc</kbd> to close
            </span>

            <button
              onClick={onClose}
              className="px-4 py-1.5 rounded-lg bg-white/[0.08] hover:bg-white/[0.14] text-[#F5F3EF] font-semibold transition-all border border-white/[0.08]"
            >
              Close
            </button>
          </div>
        </motion.div>
      </div>
    </AnimatePresence>
  )
}