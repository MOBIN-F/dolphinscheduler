/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { h } from 'vue'
import type { VNode } from 'vue'
import { NButton, NSpace, NTag, NTooltip } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { useRouter } from 'vue-router'
import type { DataTableColumns } from 'naive-ui'
import type { SyncRelation } from '@/service/modules/seatunnel-sync/types'
import styles from './index.module.scss'

const CATEGORY_TYPES: Record<string, 'info' | 'success' | 'warning' | 'error'> =
  {
    KAFKA: 'warning',
    MYSQL: 'info',
    POSTGRESQL: 'info',
    CLICKHOUSE: 'success',
    S3: 'success',
    HTTP: 'success'
  }

const withTooltip = (trigger: () => any, content?: string) =>
  content
    ? h(
        NTooltip,
        { style: { maxWidth: '560px', whiteSpace: 'pre-wrap' } },
        { trigger, default: () => content }
      )
    : trigger()

export function useColumns() {
  const { t } = useI18n()
  const router = useRouter()
  const k = (key: string, values?: Record<string, unknown>) =>
    values
      ? t(`datasource.seatunnel_sync.${key}`, values)
      : t(`datasource.seatunnel_sync.${key}`)

  /**
   * The type, the instance, then the database and the table or topic
   */
  const renderSide = (row: SyncRelation, side: 'source' | 'sink') => {
    const category = row[`${side}Category`]
    const plugin = row[`${side}Plugin`]
    const address = row[`${side}Address`]
    const connKey = row[`${side}ConnKey`]
    const database = row[`${side}DatabaseName`]
    const object = row[`${side}ObjectName`]
    const unknown = side === 'sink' && row.sinkMode === 'UNKNOWN'
    return h('div', { class: styles.side }, [
      h(NSpace, { size: 4, align: 'center', wrap: false }, () => [
        h(
          NTag,
          {
            size: 'small',
            bordered: false,
            type: CATEGORY_TYPES[category] || 'default'
          },
          () => category
        ),
        h('span', { class: styles.muted }, plugin)
      ]),
      address || connKey
        ? h(
            'div',
            { class: styles.address },
            [address, connKey ? `(${connKey})` : ''].filter(Boolean).join(' ')
          )
        : null,
      withTooltip(
        () =>
          h(
            'div',
            { class: [styles.object, unknown && styles.unknown] },
            [database, object].filter(Boolean).join(' . ') || '-'
          ),
        unknown ? `${k('unknown_sink')}: ${row.sinkRule || ''}` : undefined
      )
    ])
  }

  const renderMode = (row: SyncRelation) => {
    if (row.stale === 2) {
      return withTooltip(
        () =>
          h(NTag, { size: 'small', type: 'error', bordered: false }, () =>
            k('state_unexpanded')
          ),
        k('unexpanded_tip', { message: row.refreshMessage || '' }) +
          '\n' +
          k('rule', { rule: row.sourceRule || '' })
      )
    }
    const tags = [
      withTooltip(
        () =>
          h(
            NTag,
            {
              size: 'small',
              bordered: false,
              type: row.sourceMode === 'REGEX' ? 'info' : 'default'
            },
            () =>
              k(`mode_${row.sourceMode}`) +
              (row.sourceMode === 'LITERAL' ? '' : ' ⓘ')
          ),
        row.sourceMode === 'LITERAL'
          ? undefined
          : k('rule', { rule: row.sourceRule || '' }) +
              (row.refreshTime
                ? `\n${k('refresh_time')}: ${row.refreshTime}`
                : '')
      )
    ]
    if (row.foldedCount > 1) {
      tags.push(
        h(NTag, { size: 'small', bordered: false }, () =>
          k('folded', { count: row.foldedCount })
        )
      )
    }
    return h(NSpace, { size: 4, vertical: true }, () => tags)
  }

  const renderTask = (row: SyncRelation) =>
    h('div', { class: styles.task }, [
      h('div', { class: styles.muted }, row.projectName || '-'),
      row.workflowCode
        ? h(
            NButton,
            {
              text: true,
              type: 'primary',
              size: 'small',
              title: k('open_workflow'),
              onClick: () =>
                router.push(
                  `/projects/${row.projectCode}/workflow/definitions/${row.workflowCode}`
                )
            },
            () => row.workflowName || String(row.workflowCode)
          )
        : null,
      h('div', null, row.taskName)
    ])

  const renderRelease = (row: SyncRelation) =>
    row.releaseState === undefined || row.releaseState === null
      ? '-'
      : h(
          NTag,
          {
            size: 'small',
            bordered: false,
            type: row.releaseState === 1 ? 'success' : 'default'
          },
          () => k(row.releaseState === 1 ? 'release_online' : 'release_offline')
        )

  const renderLastRun = (row: SyncRelation) =>
    row.lastRunState
      ? h('div', null, [
          h(
            NTag,
            {
              size: 'small',
              bordered: false,
              type:
                row.lastRunState === 'SUCCESS' ||
                row.lastRunState === 'FORCED_SUCCESS'
                  ? 'success'
                  : row.lastRunState === 'FAILURE' ||
                    row.lastRunState === 'KILL'
                  ? 'error'
                  : 'info'
            },
            () => row.lastRunState
          ),
          h(
            'div',
            { class: styles.muted },
            row.lastRunStartTime || row.lastRunEndTime || ''
          )
        ])
      : h('span', { class: styles.muted }, k('never_run'))

  const renderRuns = (row: SyncRelation) =>
    withTooltip(
      () =>
        h('span', null, [
          h('span', { class: styles.success }, `✓ ${row.success7d}`),
          '  ',
          h(
            'span',
            { class: row.failure7d ? styles.failure : styles.muted },
            `✗ ${row.failure7d}`
          )
        ]),
      k('runs_tooltip', {
        s7: row.success7d,
        f7: row.failure7d,
        s30: row.success30d,
        f30: row.failure30d
      })
    )

  const renderRefresh = (row: SyncRelation) => {
    const tags: VNode[] = []
    if (row.configChanged) {
      tags.push(
        h(NTag, { size: 'small', type: 'warning', bordered: false }, () =>
          k('config_changed')
        )
      )
    }
    if (row.stale === 1) {
      tags.push(
        withTooltip(
          () =>
            h(NTag, { size: 'small', type: 'warning', bordered: false }, () =>
              k('state_stale')
            ),
          k('stale_tip') + (row.refreshMessage ? `\n${row.refreshMessage}` : '')
        )
      )
    }
    if (row.refreshStatus && row.refreshStatus !== 'OK' && row.stale !== 1) {
      tags.push(
        withTooltip(
          () =>
            h(NTag, { size: 'small', type: 'error', bordered: false }, () =>
              k(
                row.refreshStatus === 'FAILED'
                  ? 'refresh_failed'
                  : 'refresh_partial'
              )
            ),
          row.refreshMessage
        )
      )
    }
    return h('div', null, [
      h('div', { class: styles.muted }, row.refreshTime || '-'),
      tags.length ? h(NSpace, { size: 4 }, () => tags) : null
    ])
  }

  const getColumns = (): DataTableColumns<SyncRelation> => [
    { type: 'selection', width: 40 },
    {
      title: k('source'),
      key: 'source',
      minWidth: 240,
      render: (row) => renderSide(row, 'source')
    },
    {
      title: '',
      key: 'arrow',
      width: 32,
      render: () => h('span', { class: styles.arrow }, '→')
    },
    {
      title: k('sink'),
      key: 'sink',
      minWidth: 240,
      render: (row) => renderSide(row, 'sink')
    },
    { title: k('mode'), key: 'mode', width: 120, render: renderMode },
    { title: k('task'), key: 'task', minWidth: 180, render: renderTask },
    {
      title: k('release_state'),
      key: 'releaseState',
      width: 100,
      render: renderRelease
    },
    { title: k('last_run'), key: 'lastRun', width: 170, render: renderLastRun },
    { title: k('runs_7d'), key: 'runs', width: 100, render: renderRuns },
    {
      title: k('refresh_time'),
      key: 'refresh',
      width: 190,
      render: renderRefresh
    }
  ]

  return { getColumns }
}
