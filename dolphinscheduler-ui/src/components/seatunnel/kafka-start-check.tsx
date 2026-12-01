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

import { defineComponent, PropType, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import {
  NAlert,
  NButton,
  NCheckbox,
  NFormItem,
  NSpace,
  NSpin,
  NText
} from 'naive-ui'
import {
  applyKafkaStart,
  checkKafkaStart
} from '@/service/modules/seatunnel-kafka-offsets'
import type {
  KafkaStartPlan,
  KafkaStartStatus
} from '@/service/modules/seatunnel-kafka-offsets/types'
import KafkaStartPosition, {
  KafkaStartValue,
  needsStart,
  settable
} from './kafka-start-position'

const count = (n: number | null | undefined) =>
  n === null || n === undefined ? '-' : n.toLocaleString()

/**
 * @return whether the start position of a group with offsets can be changed before the start
 */
const resettable = (status: KafkaStartStatus) =>
  settable(status) && !status.error && !needsStart(status)

/**
 * The consumer groups of the Kafka sources of the SeaTunnel tasks started: a group without offsets (or with
 * expired ones) gets the chosen start position before the start, the others continue from their offsets unless
 * the user sets another start position for them. The parent calls {@code prepare()} before it starts the workflow.
 */
export default defineComponent({
  name: 'KafkaStartCheck',
  props: {
    active: {
      type: Boolean as PropType<boolean>,
      default: false
    },
    projectCode: {
      type: Number as PropType<number>,
      required: true as const
    },
    workflowCode: {
      type: Number as PropType<number>,
      default: undefined
    },
    // the tasks started, all the tasks of the workflow when empty
    taskCodes: {
      type: [String, Number, Array] as PropType<
        string | number | Array<string | number> | undefined
      >,
      default: undefined
    },
    timing: {
      type: Boolean as PropType<boolean>,
      default: false
    }
  },
  setup(props, { expose }) {
    const { t } = useI18n()
    const statuses = ref<KafkaStartStatus[]>([])
    const values = ref<KafkaStartValue[]>([])
    // a group with offsets whose start position the user sets, its preview and the confirmation of the skip
    const resets = ref<boolean[]>([])
    const plans = ref<Array<KafkaStartPlan | null>>([])
    const skipConfirmed = ref<boolean[]>([])
    const loading = ref(false)

    const codes = () => {
      const value = props.taskCodes
      if (value === undefined || value === null || value === '') return []
      if (Array.isArray(value)) return value
      return String(value)
        .split(',')
        .map((code) => code.trim())
        .filter((code) => code)
    }

    const load = async () => {
      statuses.value = []
      if (!props.workflowCode) return
      loading.value = true
      try {
        const result = await checkKafkaStart(
          props.projectCode,
          props.workflowCode,
          codes()
        )
        statuses.value = result
        values.value = result.map((status) => ({
          kind: status.expired ? 'EARLIEST' : 'LATEST',
          timestamp: null
        }))
        resets.value = result.map(() => false)
        plans.value = result.map(() => null)
        skipConfirmed.value = result.map(() => false)
      } catch (e) {
        statuses.value = []
      } finally {
        loading.value = false
      }
    }

    watch(
      () => [props.active, props.workflowCode, String(props.taskCodes ?? '')],
      () => {
        if (props.active) load()
      },
      { immediate: true }
    )

    /**
     * @return whether the start position of the group is set before the start: it needs one, or the user chose one
     */
    const chosen = (index: number) => {
      const status = statuses.value[index]
      return needsStart(status) || (resets.value[index] && resettable(status))
    }

    /**
     * Sets the chosen start positions: of the groups which need one, of the groups the user set
     *
     * @return whether the workflow may start
     */
    const prepare = async (): Promise<boolean> => {
      // everything is checked before a group is changed
      for (let i = 0; i < statuses.value.length; i++) {
        if (!chosen(i)) continue
        const value = values.value[i]
        if (value.kind === 'TIMESTAMP' && !value.timestamp) {
          window.$message.warning(t('project.kafka_start.time_placeholder'))
          return false
        }
        if (!resets.value[i] || needsStart(statuses.value[i])) continue
        const plan = plans.value[i]
        if (!plan) {
          window.$message.warning(t('project.kafka_start.check_reset_wait'))
          return false
        }
        if (plan.skipped > 0 && !skipConfirmed.value[i]) {
          window.$message.warning(
            t('project.kafka_start.check_reset_skip_required')
          )
          return false
        }
      }
      let applied = 0
      for (let i = 0; i < statuses.value.length; i++) {
        if (!chosen(i)) continue
        const status = statuses.value[i]
        const value = values.value[i]
        try {
          await applyKafkaStart(props.projectCode, {
            code: status.taskCode,
            sourceIndex: status.sourceIndex,
            kind: value.kind,
            timestamp:
              value.kind === 'TIMESTAMP'
                ? value.timestamp ?? undefined
                : undefined
          })
          applied++
        } catch (e: any) {
          window.$message.error(
            t('project.kafka_start.check_failed', {
              error: e?.message || String(e)
            })
          )
          return false
        }
      }
      if (applied > 0) {
        window.$message.success(
          t('project.kafka_start.check_applied', { n: applied })
        )
      }
      return true
    }
    expose({ prepare })

    return () => {
      if (!loading.value && !statuses.value.length) return null
      const rows = statuses.value.map((status, index) => {
        const name = status.taskName
        if (status.running) {
          return (
            <NText depth={3}>
              {t('project.kafka_start.check_running', { task: name })}
            </NText>
          )
        }
        if (!status.fromGroupOffsets) {
          return (
            <NAlert type='warning' showIcon>
              {name + ': '}
              {t('project.kafka_start.not_group_offsets', {
                mode: status.startMode
              })}
            </NAlert>
          )
        }
        if (status.problem) {
          return null
        }
        if (status.error) {
          return (
            <NAlert type='warning' showIcon>
              {name + ': '}
              {t('project.kafka_start.state_error', { error: status.error })}
            </NAlert>
          )
        }
        if (needsStart(status)) {
          return (
            <NAlert type={status.expired ? 'error' : 'warning'} showIcon>
              <NSpace vertical size='small'>
                <span>
                  {t(
                    status.expired
                      ? 'project.kafka_start.check_expired'
                      : 'project.kafka_start.check_choose',
                    { task: name, group: status.consumerGroup }
                  )}
                </span>
                <KafkaStartPosition
                  projectCode={props.projectCode}
                  status={status}
                  value={values.value[index]}
                  onUpdate:value={(value: KafkaStartValue) =>
                    (values.value[index] = value)
                  }
                />
              </NSpace>
            </NAlert>
          )
        }
        const ready = (
          <NText depth={3}>
            {t('project.kafka_start.check_ready', {
              task: name,
              lag: count(status.totalLag)
            })}
          </NText>
        )
        if (!resettable(status)) return ready
        if (!resets.value[index]) {
          return (
            <NSpace size='small' align='center'>
              {ready}
              <NButton
                text
                type='primary'
                size='small'
                onClick={() => {
                  resets.value[index] = true
                  skipConfirmed.value[index] = false
                }}
              >
                {t('project.kafka_start.check_reset')}
              </NButton>
            </NSpace>
          )
        }
        const plan = plans.value[index]
        return (
          <NAlert type='info' showIcon={false}>
            <NSpace vertical size='small'>
              <NSpace size='small' align='center'>
                <span>
                  {t('project.kafka_start.check_reset_title', {
                    task: name,
                    group: status.consumerGroup
                  })}
                </span>
                <NButton
                  text
                  type='primary'
                  size='small'
                  onClick={() => {
                    resets.value[index] = false
                    skipConfirmed.value[index] = false
                  }}
                >
                  {t('project.kafka_start.check_reset_cancel')}
                </NButton>
              </NSpace>
              <KafkaStartPosition
                projectCode={props.projectCode}
                status={status}
                value={values.value[index]}
                onUpdate:value={(value: KafkaStartValue) => {
                  values.value[index] = value
                  skipConfirmed.value[index] = false
                }}
                onUpdate:plan={(value: KafkaStartPlan | null) =>
                  (plans.value[index] = value)
                }
              />
              {plan && plan.skipped > 0 ? (
                <NCheckbox
                  checked={skipConfirmed.value[index]}
                  onUpdateChecked={(checked: boolean) =>
                    (skipConfirmed.value[index] = checked)
                  }
                >
                  <NText type='error'>
                    {t('project.kafka_start.check_reset_skip_confirm', {
                      n: count(plan.skipped)
                    })}
                  </NText>
                </NCheckbox>
              ) : null}
            </NSpace>
          </NAlert>
        )
      })
      return (
        <NFormItem label={t('project.kafka_start.check_title')}>
          <NSpin show={loading.value} size='small'>
            <NSpace vertical size='small' style='min-height: 24px'>
              {rows}
              {props.timing && statuses.value.some(needsStart) ? (
                <NText depth={3} style='font-size: 12px'>
                  {t('project.kafka_start.check_timing_tips')}
                </NText>
              ) : null}
            </NSpace>
          </NSpin>
        </NFormItem>
      )
    }
  }
})
