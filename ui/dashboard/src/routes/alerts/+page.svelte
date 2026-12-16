<svelte:options runes={true} />

<script lang="ts">
  import { onMount, onDestroy } from 'svelte'
  import PageWithMenu from '$internal/components/page/template/menu/index.svelte'
  import Card from '$internal/components/card/index.svelte'
  import Pager from '$internal/components/pager/index.svelte'
  import { Icon } from '$lib/components'
  import * as api from '$internal/api'
  import i18n from '$internal/i18n'
  import {
    alertSignedTime,
    alertTypeLabel,
    alertTypeTone,
    formatAlertTime,
    type AlertItem,
  } from '$internal/utils/alerts'

  const t = $derived($i18n.t)
  const i18nLocal = $derived({ t, baseKey: 'comp.pager' })

  const REFRESH_MS = 30_000
  const PAGE_SIZE = 20

  let alerts: AlertItem[] = $state([])
  let total = $state(0)
  let loading = $state(true)
  let error: string | null = $state(null)
  // Keyed by the stored row id: sequence numbers can repeat in the store.
  let expanded: number | null = $state(null)
  let currentPage = $state(1)
  let timer: ReturnType<typeof setInterval> | undefined

  // Drops a response that a newer request has superseded, so a slow
  // auto-refresh cannot overwrite the page the user has just moved to.
  let requestId = 0

  async function load() {
    const id = ++requestId
    const result = await api.getAlerts({ offset: (currentPage - 1) * PAGE_SIZE, limit: PAGE_SIZE })
    if (id !== requestId) {
      return
    }

    loading = false
    if (result.ok) {
      alerts = result.data?.alerts ?? []
      total = result.data?.total ?? 0
      error = null
    } else {
      error = result.error?.message ?? t('page.alerts.error')
    }
  }

  function onPageChange(e: { value: { page: number } }) {
    if (e.value.page === currentPage) {
      return
    }
    currentPage = e.value.page
    expanded = null
    load()
  }

  function toggle(id: number) {
    expanded = expanded === id ? null : id
  }

  onMount(() => {
    load()
    timer = setInterval(load, REFRESH_MS)
  })

  onDestroy(() => clearInterval(timer))
</script>

<PageWithMenu testId="alerts-page">
  <Card contentPadding="0" showFooter={!error && total > PAGE_SIZE}>
    {#snippet title()}
      <span>{t('page.alerts.title')}</span>
    {/snippet}
    {#snippet headerTools()}
      <button class="icon-button with-text" onclick={() => load()}>
        <Icon name="icon-refresh-line" size={16} />
        <span>{t('page.alerts.refresh')}</span>
      </button>
    {/snippet}

    {#if loading}
      <div class="state">…</div>
    {:else if error}
      <div class="state error">
        <p>{t('page.alerts.error')}</p>
        <p class="detail">{error}</p>
      </div>
    {:else if alerts.length === 0}
      <div class="state">{t('page.alerts.empty')}</div>
    {:else}
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th class="num">{t('page.alerts.col-seq')}</th>
              <th>{t('page.alerts.col-type')}</th>
              <th>{t('page.alerts.col-alert-time')}</th>
              <th>{t('page.alerts.col-received')}</th>
              <th>{t('page.alerts.col-processed')}</th>
              <th>{t('page.alerts.col-summary')}</th>
            </tr>
          </thead>
          <tbody>
            {#each alerts as a (a.id)}
              {@const signed = alertSignedTime(a)}
              {@const received = formatAlertTime(a.received_at)}
              {@const open = expanded === a.id}
              <tr class="row" class:open onclick={() => toggle(a.id)}>
                <td class="num">
                  <!-- The row click is a mouse shortcut; this button is the keyboard and screen-reader control. -->
                  <button
                    type="button"
                    class="disclosure"
                    aria-expanded={open}
                    aria-controls="alert-detail-{a.id}"
                    aria-label={t('page.alerts.toggle-details', { seq: a.sequence_number })}
                    onclick={(e) => {
                      e.stopPropagation()
                      toggle(a.id)
                    }}
                  >
                    <Icon
                      name={open ? 'icon-chevron-down-line' : 'icon-chevron-right-line'}
                      size={12}
                    />
                    <span>{a.sequence_number}</span>
                  </button>
                </td>
                <td>
                  <span class="badge {alertTypeTone(a.type_name)}"
                    >{alertTypeLabel(a.type_name)}</span
                  >
                </td>
                <td class="time" title={signed.utc}>{signed.local}</td>
                <td class="time" title={received.utc}>{received.local}</td>
                <td>{a.processed ? t('page.alerts.yes') : t('page.alerts.no')}</td>
                <td class="summary">{a.summary || '-'}</td>
              </tr>
              {#if open}
                <tr class="detail-row" id="alert-detail-{a.id}">
                  <td colspan="6">
                    <div class="detail-line">
                      <span class="label">{t('page.alerts.hash')}</span>
                      <code>{a.hash}</code>
                    </div>
                    <div class="detail-line">
                      <span class="label">{t('page.alerts.raw')}</span>
                      <code class="raw">{a.raw}</code>
                    </div>
                  </td>
                </tr>
              {/if}
            {/each}
          </tbody>
        </table>
      </div>
    {/if}

    {#snippet footer()}
      <Pager
        i18n={i18nLocal}
        expandUp={true}
        totalItems={total}
        showPageSize={false}
        showQuickNav={false}
        value={{ page: currentPage, pageSize: PAGE_SIZE }}
        hasBoundaryRight={true}
        onchange={onPageChange}
      />
    {/snippet}
  </Card>
</PageWithMenu>

<style>
  .table-wrap {
    width: 100%;
    overflow-x: auto;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    color: var(--app-color);
  }
  th,
  td {
    padding: 10px 16px;
    text-align: left;
    border-bottom: 1px solid var(--app-border-color);
    vertical-align: top;
  }
  th {
    font-weight: 600;
    color: var(--comp-label-color);
    white-space: nowrap;
  }
  .num {
    width: 70px;
    text-align: right;
  }
  .time {
    white-space: nowrap;
  }
  .row {
    cursor: pointer;
  }
  .row:hover,
  .row.open {
    background: var(--app-subtle-bg-color);
  }
  .disclosure {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 0;
    border: none;
    background: none;
    color: inherit;
    font: inherit;
    cursor: pointer;
  }
  .disclosure:focus-visible {
    outline: 2px solid var(--app-color);
    outline-offset: 2px;
  }
  .summary {
    word-break: break-word;
  }
  .detail-row td {
    background: var(--app-subtle-bg-color);
  }
  .detail-line {
    display: flex;
    gap: 12px;
    padding: 4px 0;
  }
  .detail-line .label {
    flex: none;
    width: 48px;
    color: var(--comp-label-color);
  }
  .detail-line code {
    font-family: 'JetBrains Mono', monospace;
    font-size: 12px;
    word-break: break-all;
  }
  /* Tinted badges, matching the type badges on the settings page. */
  .badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 4px;
    font-size: 12px;
    font-weight: 500;
    white-space: nowrap;
  }
  .badge.info {
    background: rgba(59, 130, 246, 0.2);
    color: #3b82f6;
  }
  .badge.warning {
    background: rgba(245, 158, 11, 0.2);
    color: #f59e0b;
  }
  .badge.danger {
    background: rgba(239, 68, 68, 0.2);
    color: #ef4444;
  }
  .badge.neutral {
    background: var(--app-subtle-bg-color);
    color: var(--comp-label-color);
  }
  .state {
    padding: 40px 24px;
    text-align: center;
    color: var(--comp-label-color);
  }
  .state.error p {
    margin: 0;
  }
  .state.error .detail {
    margin-top: 8px;
    font-size: 13px;
  }

  /* Copied from the admin page, where these button classes are scoped. */
  .icon-button {
    background-color: transparent;
    border: none;
    color: var(--comp-label-color);
    cursor: pointer;
    padding: 0.5rem;
    border-radius: 0.25rem;
    transition: all 0.2s ease;
    display: flex;
    align-items: center;
    justify-content: center;
  }
  .icon-button.with-text {
    gap: 0.5rem;
    padding: 0.5rem 0.75rem;
  }
  .icon-button:hover {
    color: #3b82f6;
    background-color: var(--comp-bg-color);
  }
</style>
