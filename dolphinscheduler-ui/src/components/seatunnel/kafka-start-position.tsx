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

import { defineComponent, h, PropType, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import {
  NAlert,
  NButton,
  NCollapse,
  NCollapseItem,
  NDataTable,
  NDatePicker,
  NPopconfirm,
  NRadio,
  NRadioGroup,
  NSpace,
  NSpin,
  NTag,
  NText
} from 'naive-ui'
import { format } from 'date-fns'
import {
  applyKafkaStart,
  previewKafkaStart
} from '@/service/modules/seatunnel-kafka-offsets'
import type {
  KafkaStartKind,
  KafkaStartPlan,
  KafkaStartStatus
} from '@/service/modules/seatunnel-kafka-offsets/types'

export interface KafkaStartValue {
  kind: KafkaStartKind
  timestamp: number | null
}

const count = (n: number | null | undefined) =>
  n === null || n === undefined ? '-' : n.toLocaleString()

const time = (value: number | null | undefined, pattern = 'yyyy-MM-dd HH:mm') =>
  value === null || value === undefined ? '-' : format(value, pattern)

/**
 * @return whether the start position of the source must be chosen before the job starts
 */
export const needsStart = (status: KafkaStartStatus) =>
  status.fromGroupOffsets &&
  !status.problem &&
  !status.error &&
  !status.running &&
  (!status.initialized || status.expired)

/**
 * @return whether the start position of the source can be set now
 */
export const settable = (status: KafkaStartStatus) =>
  status.fromGroupOffsets && !status.problem && !status.running

/**
 * The state of the consumer group of a Kafka source: where its job starts
 */
export const KafkaStartState = defineComponent({
  name: 'KafkaStartState',
  props: {
    status: {
      type: Object as PropType<KafkaStartStatus>,
      required: true as const
    }
  },
  setup(props) {
    const { t } = useI18n()
    return () => {
      const status = props.status
      const alerts = []
      if (!status.fromGroupOffsets) {
        alerts.push(
          <NAlert type='warning' showIcon>
            {t('project.kafka_start.not_group_offsets', {
              mode: status.startMode
            })}
          </NAlert>
        )
      } else if (status.problem) {
        alerts.push(
          <NAlert type='warning' showIcon>
            {status.problem}
          </NAlert>
        )
      } else if (status.error) {
        alerts.push(
          <NAlert type='error' showIcon>
            {t('project.kafka_start.state_error', { error: status.error })}
          </NAlert>
        )
      } else if (status.expired) {
        alerts.push(
          <NAlert type='error' showIcon>
            {t('project.kafka_start.state_expired')}
          </NAlert>
        )
      } else if (!status.initialized) {
        alerts.push(
          <NAlert type='warning' showIcon>
            {t('project.kafka_start.state_new')}
          </NAlert>
        )
      } else {
        alerts.push(
          <NAlert type='success' showIcon>
            {t('project.kafka_start.state_ready', {
              lag: count(status.totalLag)
            })}
          </NAlert>
        )
      }
      if (status.running) {
        alerts.push(
          <NAlert type='info' showIcon>
            {t('project.kafka_start.running')}
          </NAlert>
        )
      }
      return (
        <NSpace vertical size='small'>
          <NSpace size='small' align='center'>
            <NText depth={3}>{t('project.kafka_start.group')}</NText>
            <NTag size='small' bordered={false}>
              {status.consumerGroup}
            </NTag>
            <NText depth={3}>{t('project.kafka_start.topics')}</NText>
            <span>{status.topics}</span>
            {status.earliestTime ? (
              <NText depth={3}>
                {t('project.kafka_start.earliest_kept', {
                  time: time(status.earliestTime)
                })}
              </NText>
            ) : null}
          </NSpace>
          {alerts}
          {status.partitions && status.partitions.length ? (
            <NCollapse>
              <NCollapseItem
                title={t('project.kafka_start.partitions')}
                name='partitions'
              >
                <NDataTable
                  size='small'
                  maxHeight={240}
                  data={status.partitions}
                  columns={[
                    {
                      title: t('project.kafka_start.partition'),
                      key: 'partition',
                      render: (row: any) => row.topic + '-' + row.partition
                    },
                    {
                      title: t('project.kafka_start.committed'),
                      key: 'committed',
                      render: (row: any) =>
                        row.committed === null
                          ? h(
                              NText,
                              { type: 'warning' },
                              {
                                default: () =>
                                  t('project.kafka_start.not_committed')
                              }
                            )
                          : h(
                              NText,
                              { type: row.expired ? 'error' : 'default' },
                              { default: () => count(row.committed) }
                            )
                    },
                    {
                      title: t('project.kafka_start.range'),
                      key: 'range',
                      render: (row: any) =>
                        count(row.earliest) + ' ~ ' + count(row.end)
                    },
                    {
                      title: t('project.kafka_start.lag'),
                      key: 'lag',
                      render: (row: any) => count(row.lag)
                    }
                  ]}
                />
              </NCollapseItem>
            </NCollapse>
          ) : null}
        </NSpace>
      )
    }
  }
})

/**
 * Chooses the start position of a Kafka source, with the messages skipped or read again; it is set with the button,
 * or by the parent with the chosen value
 */
export default defineComponent({
  name: 'KafkaStartPosition',
  props: {
    projectCode: {
      type: Number as PropType<number>,
      required: true as const
    },
    status: {
      type: Object as PropType<KafkaStartStatus>,
      required: true as const
    },
    value: {
      type: Object as PropType<KafkaStartValue>,
      default: () => ({ kind: 'LATEST', timestamp: null })
    },
    applyButton: {
      type: Boolean as PropType<boolean>,
      default: false
    }
  },
  // update:plan: the preview of the chosen position, null while it is computed or when it failed
  emits: ['update:value', 'update:plan', 'applied'],
  setup(props, { emit }) {
    const { t } = useI18n()
    const plan = ref<KafkaStartPlan | null>(null)
    const loading = ref(false)
    const applying = ref(false)
    const failure = ref<string | null>(null)
    let sequence = 0
    let timer: ReturnType<typeof setTimeout> | undefined

    const request = () => ({
      code: props.status.taskCode,
      sourceIndex: props.status.sourceIndex,
      kind: props.value.kind,
      timestamp:
        props.value.kind === 'TIMESTAMP'
          ? props.value.timestamp ?? undefined
          : undefined
    })

    const preview = () => {
      if (timer) clearTimeout(timer)
      plan.value = null
      emit('update:plan', null)
      failure.value = null
      if (!settable(props.status) || props.status.error) return
      if (props.value.kind === 'TIMESTAMP' && !props.value.timestamp) return
      const current = ++sequence
      loading.value = true
      timer = setTimeout(async () => {
        try {
          const result = await previewKafkaStart(props.projectCode, request())
          if (current === sequence) {
            plan.value = result
            emit('update:plan', result)
          }
        } catch (e: any) {
          if (current === sequence) failure.value = e?.message || String(e)
        } finally {
          if (current === sequence) loading.value = false
        }
      }, 300)
    }
    watch(
      () => [props.value.kind, props.value.timestamp, props.status],
      preview,
      { immediate: true }
    )

    const update = (value: Partial<KafkaStartValue>) =>
      emit('update:value', { ...props.value, ...value })

    const positionLabel = () =>
      props.value.kind === 'TIMESTAMP'
        ? time(props.value.timestamp, 'yyyy-MM-dd HH:mm:ss')
        : t('project.kafka_start.' + props.value.kind.toLowerCase())

    const apply = async () => {
      applying.value = true
      try {
        const result = await applyKafkaStart(props.projectCode, request())
        window.$message.success(t('project.kafka_start.applied'))
        emit('applied', result)
      } finally {
        applying.value = false
      }
    }

    const renderPlan = () => {
      if (loading.value) {
        return (
          <NSpace size='small' align='center'>
            <NSpin size='small' />
            <NText depth={3}>{t('project.kafka_start.preview_loading')}</NText>
          </NSpace>
        )
      }
      if (failure.value) {
        return <NText type='error'>{failure.value}</NText>
      }
      const result = plan.value
      if (!result) return null
      const parts = []
      if (result.skipped > 0) {
        parts.push(
          <NText type='error' strong>
            {t('project.kafka_start.skipped', { n: count(result.skipped) })}
          </NText>
        )
      }
      if (result.reread > 0) {
        parts.push(
          <NText type='warning' strong>
            {t('project.kafka_start.reread', { n: count(result.reread) })}
          </NText>
        )
      }
      if (!parts.length && props.status.initialized) {
        parts.push(<NText>{t('project.kafka_start.unchanged')}</NText>)
      }
      parts.push(
        <NText depth={3}>
          {t('project.kafka_start.pending', { n: count(result.pending) })}
        </NText>
      )
      return <NSpace size='small'>{parts}</NSpace>
    }

    return () => {
      const disabled = !settable(props.status) || !!props.status.error
      const kinds: KafkaStartKind[] = ['LATEST', 'EARLIEST', 'TIMESTAMP']
      return (
        <NSpace vertical size='small'>
          <NRadioGroup
            value={props.value.kind}
            disabled={disabled}
            onUpdateValue={(kind: KafkaStartKind) => update({ kind })}
          >
            <NSpace>
              {kinds.map((kind) => (
                <NRadio value={kind}>
                  {t('project.kafka_start.' + kind.toLowerCase())}
                  <NText depth={3} style='margin-left: 4px; font-size: 12px'>
                    {t('project.kafka_start.' + kind.toLowerCase() + '_tips')}
                  </NText>
                </NRadio>
              ))}
            </NSpace>
          </NRadioGroup>
          {props.value.kind === 'TIMESTAMP' ? (
            <NDatePicker
              type='datetime'
              clearable
              disabled={disabled}
              placeholder={t('project.kafka_start.time_placeholder')}
              value={props.value.timestamp}
              isDateDisabled={(ts: number) => ts > Date.now()}
              onUpdateValue={(timestamp: number | null) =>
                update({ timestamp })
              }
              style='width: 240px'
            />
          ) : null}
          {disabled ? null : renderPlan()}
          {props.applyButton && !disabled ? (
            <NPopconfirm onPositiveClick={apply}>
              {{
                trigger: () => (
                  <NButton
                    type={
                      plan.value && plan.value.skipped > 0 ? 'error' : 'primary'
                    }
                    size='small'
                    loading={applying.value}
                    disabled={
                      !plan.value ||
                      (props.value.kind === 'TIMESTAMP' &&
                        !props.value.timestamp)
                    }
                  >
                    {t('project.kafka_start.apply')}
                  </NButton>
                ),
                default: () =>
                  t(
                    plan.value && plan.value.skipped > 0
                      ? 'project.kafka_start.apply_confirm_skip'
                      : 'project.kafka_start.apply_confirm',
                    {
                      group: props.status.consumerGroup,
                      position: positionLabel(),
                      n: count(plan.value?.skipped)
                    }
                  )
              }}
            </NPopconfirm>
          ) : null}
        </NSpace>
      )
    }
  }
})
