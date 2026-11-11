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

import {
  computed,
  defineComponent,
  onBeforeUnmount,
  PropType,
  ref,
  watch
} from 'vue'
import {
  NAlert,
  NCollapse,
  NCollapseItem,
  NDataTable,
  NEmpty,
  NRadioButton,
  NRadioGroup,
  NSpin,
  NTag,
  NTooltip
} from 'naive-ui'
import type { DataTableColumns } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { getSeatunnelLineage } from '@/service/modules/ai'
import type {
  ColumnMapping,
  ConnectionContextReq,
  FieldLineage,
  LineageStatus,
  LineageStep,
  SinkLineage
} from '@/service/modules/ai/types'
import styles from './field-lineage.module.scss'

const props = {
  script: {
    type: String as PropType<string>,
    default: ''
  },
  connections: {
    type: Object as PropType<ConnectionContextReq | null>,
    default: null
  },
  projectCode: {
    type: Number as PropType<number>,
    required: true as const
  },
  taskCode: {
    type: Number as PropType<number>,
    default: undefined
  },
  height: {
    type: String as PropType<string>,
    default: 'calc(100vh - 360px)'
  }
}

const PROBLEMS: LineageStatus[] = [
  'TYPE_MISMATCH',
  'MISSING_REQUIRED',
  'MISSING_OPTIONAL',
  'NOT_A_COLUMN',
  'NAME_MISMATCH',
  'UNKNOWN'
]

const STATUS_TYPE: Record<
  LineageStatus,
  'success' | 'info' | 'warning' | 'error' | 'default'
> = {
  OK: 'success',
  CONVERTED: 'info',
  TYPE_MISMATCH: 'error',
  MISSING_REQUIRED: 'error',
  MISSING_OPTIONAL: 'warning',
  DEFAULTED: 'default',
  NOT_A_COLUMN: 'error',
  NAME_MISMATCH: 'error',
  UNKNOWN: 'warning'
}

/**
 * The fields of the config from the sources to the sinks: for each sink column the source field writing it, the
 * transforms on the way and whether the types fit; the columns no field writes and the source fields no sink gets.
 */
export default defineComponent({
  name: 'FieldLineagePanel',
  props,
  setup(props) {
    const { t } = useI18n()
    const lineage = ref<FieldLineage | null>(null)
    const loading = ref(false)
    const failed = ref<string | null>(null)
    const onlyProblems = ref(false)
    let timer: ReturnType<typeof setTimeout> | null = null
    // Only the answer to the last request is shown
    let sequence = 0

    const load = async () => {
      const id = ++sequence
      loading.value = true
      try {
        const result = await getSeatunnelLineage({
          projectCode: props.projectCode,
          taskCode: props.taskCode,
          script: props.script,
          connections: props.connections
        })
        if (id === sequence) {
          lineage.value = result
          failed.value = null
        }
      } catch (error: any) {
        if (id === sequence) {
          failed.value = error?.message || String(error)
        }
      } finally {
        if (id === sequence) loading.value = false
      }
    }

    watch(
      () => [props.script, JSON.stringify(props.connections)],
      () => {
        if (timer) clearTimeout(timer)
        timer = setTimeout(load, 500)
      },
      { immediate: true }
    )
    onBeforeUnmount(() => {
      if (timer) clearTimeout(timer)
      sequence++
    })

    // the rows which do not match: the names in red
    const danger = (row: ColumnMapping) => STATUS_TYPE[row.status] === 'error'

    const statusLabel = (status: LineageStatus) =>
      t(`project.node.ai_lineage_status_${status.toLowerCase()}`)

    const typeTag = (type: string | null | undefined) =>
      type ? (
        <NTag size='tiny' bordered={false} class={styles.type}>
          {type}
        </NTag>
      ) : null

    const renderSource = (row: ColumnMapping) => {
      if (!row.source) {
        return row.steps.length ? (
          <span class={styles.muted}>
            {t('project.node.ai_lineage_computed')}
          </span>
        ) : (
          <span class={styles.muted}>—</span>
        )
      }
      return (
        <div class={styles.cell}>
          <span class={[styles.name, danger(row) && styles.danger]}>
            {row.source.path}
          </span>
          {typeTag(row.source.type)}
        </div>
      )
    }

    const renderStep = (step: LineageStep) => {
      const label = `${step.plugin} · ${t(
        `project.node.ai_lineage_kind_${step.kind}`
      )}`
      const tag = (
        <NTag
          size='tiny'
          bordered={false}
          type={step.kind === 'rename' ? 'default' : 'info'}
        >
          {label}
        </NTag>
      )
      const detail = step.expression
        ? step.kind === 'rename'
          ? `${step.expression} →`
          : step.expression
        : null
      return (
        <div class={styles.step}>
          {tag}
          {detail ? (
            <NTooltip style={{ maxWidth: '560px' }}>
              {{
                trigger: () => <code class={styles.expression}>{detail}</code>,
                default: () => (
                  <code class={styles['expression-full']}>
                    {step.expression}
                    {step.type ? ` : ${step.type}` : ''}
                  </code>
                )
              }}
            </NTooltip>
          ) : null}
        </div>
      )
    }

    const renderSteps = (row: ColumnMapping) =>
      row.steps.length ? (
        <div class={styles.steps}>{row.steps.map(renderStep)}</div>
      ) : row.source ? (
        <span class={styles.muted}>{t('project.node.ai_lineage_direct')}</span>
      ) : null

    const renderColumn = (row: ColumnMapping, sink: SinkLineage) => (
      <div class={styles.cell}>
        <span class={[styles.name, danger(row) && styles.danger]}>
          {row.column}
        </span>
        {sink.existingTable && row.columnType ? (
          <NTooltip>
            {{
              trigger: () => typeTag(row.columnType),
              default: () =>
                row.schemaType
                  ? t('project.node.ai_lineage_schema_type', {
                      type: row.schemaType
                    })
                  : row.columnType
            }}
          </NTooltip>
        ) : (
          typeTag(row.fieldType)
        )}
        {row.primaryKey ? (
          <NTag size='tiny' type='info' bordered={false}>
            {t('project.node.ai_field_primary_key')}
          </NTag>
        ) : null}
        {row.required ? (
          <NTag size='tiny' type='warning' bordered={false}>
            {t('project.node.ai_field_not_null')}
          </NTag>
        ) : null}
      </div>
    )

    const renderStatus = (row: ColumnMapping) => {
      const tag = (
        <NTag size='small' bordered={false} type={STATUS_TYPE[row.status]}>
          {statusLabel(row.status)}
        </NTag>
      )
      return row.message ? (
        <NTooltip style={{ maxWidth: '560px', whiteSpace: 'pre-wrap' }}>
          {{ trigger: () => tag, default: () => row.message }}
        </NTooltip>
      ) : (
        tag
      )
    }

    const columns = (sink: SinkLineage): DataTableColumns<ColumnMapping> => [
      {
        title: t('project.node.ai_lineage_source'),
        key: 'source',
        width: '28%',
        render: renderSource
      },
      {
        title: t('project.node.ai_lineage_transform'),
        key: 'steps',
        width: '32%',
        render: renderSteps
      },
      {
        title: t(
          sink.existingTable
            ? 'project.node.ai_lineage_sink_column'
            : 'project.node.ai_lineage_sink_field'
        ),
        key: 'column',
        width: '28%',
        render: (row) => renderColumn(row, sink)
      },
      {
        title: t('project.node.ai_lineage_status'),
        key: 'status',
        width: '12%',
        render: renderStatus
      }
    ]

    const summary = (sink: SinkLineage) => {
      const count = (statuses: LineageStatus[]) =>
        sink.columns.filter((column) => statuses.includes(column.status)).length
      const missing = count(['MISSING_REQUIRED', 'MISSING_OPTIONAL'])
      const defaults = count(['DEFAULTED'])
      const problems = count([
        'TYPE_MISMATCH',
        'NOT_A_COLUMN',
        'NAME_MISMATCH',
        'UNKNOWN'
      ])
      return (
        <span>
          {t('project.node.ai_lineage_summary', {
            columns: sink.columns.length,
            mapped: count(['OK', 'CONVERTED']),
            converted: count(['CONVERTED'])
          })}
          {' · '}
          <span class={count(['MISSING_REQUIRED']) ? styles.danger : ''}>
            {t('project.node.ai_lineage_summary_missing', { n: missing })}
          </span>
          {defaults ? (
            <span>
              {' · '}
              {t('project.node.ai_lineage_summary_defaults', { n: defaults })}
            </span>
          ) : null}
          {' · '}
          <span class={problems ? styles.danger : ''}>
            {t('project.node.ai_lineage_summary_problems', { n: problems })}
          </span>
        </span>
      )
    }

    const rowClass = (row: ColumnMapping) =>
      styles[`row-${STATUS_TYPE[row.status]}`] || ''

    const renderSink = (sink: SinkLineage) => {
      const rows = onlyProblems.value
        ? sink.columns.filter((column) => PROBLEMS.includes(column.status))
        : sink.columns
      return (
        <div class={styles.sink}>
          <div class={styles['sink-header']}>
            <span class={styles['sink-title']}>
              {t('project.node.ai_lineage_sink_title', {
                table: sink.table || '-',
                plugin: sink.plugin
              })}
              {sink.binding === 'positional' || sink.binding === 'named' ? (
                <NTag
                  size='small'
                  type='info'
                  bordered={false}
                  class={styles.binding}
                >
                  {t(`project.node.ai_lineage_binding_${sink.binding}`)}
                </NTag>
              ) : null}
            </span>
            <span class={styles.muted}>
              {sink.existingTable
                ? summary(sink)
                : t('project.node.ai_lineage_new_table')}
            </span>
          </div>
          <NDataTable
            size='small'
            columns={columns(sink)}
            data={rows}
            rowKey={(row: ColumnMapping) => row.column}
            rowClassName={rowClass}
            maxHeight={props.height}
            virtualScroll={rows.length > 50}
            bordered={false}
          />
          {sink.unwritten.length ? (
            <NCollapse class={styles.unwritten}>
              <NCollapseItem
                title={t('project.node.ai_lineage_unwritten', {
                  n: sink.unwritten.length
                })}
                name='unwritten'
              >
                <div class={styles.tags}>
                  {sink.unwritten.map((field) => (
                    <NTag size='small' bordered={false}>
                      {field.path}
                      {field.type ? (
                        <span class={styles.muted}> {field.type}</span>
                      ) : null}
                    </NTag>
                  ))}
                </div>
              </NCollapseItem>
            </NCollapse>
          ) : null}
        </div>
      )
    }

    const hasSinks = computed(() => !!lineage.value?.sinks.length)

    return () => (
      <div class={styles['lineage-panel']}>
        <div class={styles.toolbar}>
          <span class={styles.muted}>{t('project.node.ai_lineage_hint')}</span>
          <NRadioGroup
            size='small'
            value={onlyProblems.value ? 'problems' : 'all'}
            onUpdateValue={(value: string) =>
              (onlyProblems.value = value === 'problems')
            }
          >
            <NRadioButton value='all'>
              {t('project.node.ai_lineage_filter_all')}
            </NRadioButton>
            <NRadioButton value='problems'>
              {t('project.node.ai_lineage_filter_problems')}
            </NRadioButton>
          </NRadioGroup>
        </div>
        <NSpin show={loading.value} size='small'>
          {failed.value ? (
            <NAlert type='error' showIcon={false}>
              {t('project.node.ai_lineage_failed')}: {failed.value}
            </NAlert>
          ) : null}
          {lineage.value?.notes.length ? (
            <NAlert type='info' showIcon={false} class={styles.notes}>
              <div>{t('project.node.ai_lineage_not_known')}</div>
              <ul>
                {lineage.value.notes.map((note) => (
                  <li>{note}</li>
                ))}
              </ul>
            </NAlert>
          ) : null}
          {hasSinks.value ? (
            lineage.value!.sinks.map(renderSink)
          ) : !loading.value && !failed.value ? (
            <NEmpty description={t('project.node.ai_lineage_empty')} />
          ) : (
            <div class={styles.placeholder} />
          )}
        </NSpin>
      </div>
    )
  }
})
