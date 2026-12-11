import { describe, expect, it } from 'vitest'
import { alertSignedTime, alertTypeLabel, alertTypeTone, formatAlertTime } from './alerts'

describe('alertTypeLabel', () => {
  it.each([
    ['informational', 'Informational'],
    ['freeze_utxo', 'Freeze UTXO'],
    ['unfreeze_utxo', 'Unfreeze UTXO'],
    ['confiscate_utxo', 'Confiscate UTXO'],
    ['ban_peer', 'Ban peer'],
    ['unban_peer', 'Unban peer'],
    ['invalidate_block', 'Invalidate block'],
    ['set_keys', 'Set keys'],
    ['unknown', 'Unknown'],
    ['something_new', 'Unknown'],
  ])('%s -> %s', (typeName, label) => {
    expect(alertTypeLabel(typeName)).toBe(label)
  })
})

describe('alertTypeTone', () => {
  it.each([
    ['informational', 'info'],
    ['freeze_utxo', 'warning'],
    ['confiscate_utxo', 'danger'],
    ['invalidate_block', 'danger'],
    ['unknown', 'neutral'],
  ])('%s -> %s', (typeName, tone) => {
    expect(alertTypeTone(typeName)).toBe(tone)
  })
})

describe('formatAlertTime', () => {
  it('returns a dash for a missing time', () => {
    expect(formatAlertTime(null)).toEqual({ local: '-', utc: '' })
  })

  it('returns the UTC form for the tooltip', () => {
    expect(formatAlertTime('2023-11-14T22:13:20Z').utc).toBe('2023-11-14 22:13:20 UTC')
  })

  it('returns a dash for an unparseable time', () => {
    expect(formatAlertTime('not a time')).toEqual({ local: '-', utc: '' })
  })
})

describe('alertSignedTime', () => {
  it('returns a dash for the genesis alert', () => {
    expect(alertSignedTime({ sequence_number: 0, timestamp: '2923-11-01T01:01:01Z' })).toEqual({
      local: '-',
      utc: '',
    })
  })

  it('formats the time of any later alert', () => {
    expect(alertSignedTime({ sequence_number: 1, timestamp: '2023-11-14T22:13:20Z' }).utc).toBe(
      '2023-11-14 22:13:20 UTC',
    )
  })
})
