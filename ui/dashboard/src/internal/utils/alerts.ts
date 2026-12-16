export interface AlertItem {
  id: number // stored row id; unique, unlike sequence_number
  sequence_number: number
  hash: string
  alert_type: number
  type_name: string
  timestamp: string | null
  received_at: string
  processed: boolean
  summary: string
  raw: string
}

export interface AlertsResponse {
  alerts: AlertItem[]
  total: number
  latest_sequence: number
}

export type AlertTone = 'info' | 'warning' | 'danger' | 'neutral'

const TYPES: Record<string, { label: string; tone: AlertTone }> = {
  informational: { label: 'Informational', tone: 'info' },
  freeze_utxo: { label: 'Freeze UTXO', tone: 'warning' },
  unfreeze_utxo: { label: 'Unfreeze UTXO', tone: 'warning' },
  confiscate_utxo: { label: 'Confiscate UTXO', tone: 'danger' },
  ban_peer: { label: 'Ban peer', tone: 'warning' },
  unban_peer: { label: 'Unban peer', tone: 'warning' },
  invalidate_block: { label: 'Invalidate block', tone: 'danger' },
  set_keys: { label: 'Set keys', tone: 'warning' },
}

export function alertTypeLabel(typeName: string): string {
  return TYPES[typeName]?.label ?? 'Unknown'
}

export function alertTypeTone(typeName: string): AlertTone {
  return TYPES[typeName]?.tone ?? 'neutral'
}

const pad = (n: number) => String(n).padStart(2, '0')

// local is shown in the table; utc goes in the tooltip.
export function formatAlertTime(iso: string | null): { local: string; utc: string } {
  if (!iso) {
    return { local: '-', utc: '' }
  }

  const d = new Date(iso)
  if (Number.isNaN(d.getTime())) {
    return { local: '-', utc: '' }
  }

  const utc =
    `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ` +
    `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())} UTC`

  return { local: d.toLocaleString(), utc }
}

// The genesis alert (sequence 0) is created locally with a placeholder time hard-coded
// in go-alert-system (year 2923), so it has no meaningful alert time to show.
export function alertSignedTime(alert: Pick<AlertItem, 'sequence_number' | 'timestamp'>): {
  local: string
  utc: string
} {
  return formatAlertTime(alert.sequence_number === 0 ? null : alert.timestamp)
}
