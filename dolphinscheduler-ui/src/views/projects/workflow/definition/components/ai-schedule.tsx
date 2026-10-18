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

import { defineComponent, PropType, ref } from 'vue'
import { NButton, NInput, NInputGroup, NSpace } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import { format } from 'date-fns'
import { suggestSchedule } from '@/service/modules/ai'
import type { ScheduleSuggestion } from '@/service/modules/ai/types'
import styles from './ai-schedule.module.scss'

/**
 * The fields of the timing form set by the AI
 */
export interface TimingForm {
  crontab: string
  startEndTime: Array<Date | number>
  timezoneId: string
}

const props = {
  form: {
    type: Object as PropType<TimingForm>,
    required: true as const
  }
}

const TIME_FORMAT = 'yyyy-MM-dd HH:mm:ss'

/**
 * The time of the form is shown as is in the timezone of the schedule, as the preview of the schedules does
 */
const toDate = (time: string) => {
  const [date, clock = '00:00:00'] = time.split(' ')
  const [year, month, day] = date.split('-').map(Number)
  const [hour, minute, second] = clock.split(':').map(Number)
  return new Date(year, month - 1, day, hour, minute, second || 0)
}

/**
 * Describe the schedule in natural language, the AI suggests the expression, the start and end times and the
 * timezone. The suggestion is shown first and applied to the form by the user.
 */
export default defineComponent({
  name: 'AiSchedule',
  props,
  // The fields to set in the form, Partial<TimingForm>
  emits: ['apply'],
  setup(props, { emit }) {
    const { t } = useI18n()
    const text = ref('')
    const loading = ref(false)
    const suggestion = ref<ScheduleSuggestion | null>(null)

    const formTime = (index: number) => {
      const value = props.form.startEndTime?.[index]
      return value ? format(new Date(value), TIME_FORMAT) : undefined
    }

    const generate = async () => {
      if (!text.value.trim() || loading.value) return
      loading.value = true
      try {
        suggestion.value = await suggestSchedule({
          text: text.value.trim(),
          timezoneId: props.form.timezoneId,
          crontab: props.form.crontab,
          startTime: formTime(0),
          endTime: formTime(1)
        })
      } finally {
        loading.value = false
      }
    }

    const apply = () => {
      const value = suggestion.value
      if (!value || !value.crontab) return
      const fields: Partial<TimingForm> = { crontab: value.crontab }
      if (value.startTime || value.endTime) {
        fields.startEndTime = [
          value.startTime
            ? toDate(value.startTime)
            : props.form.startEndTime?.[0] || new Date(),
          value.endTime
            ? toDate(value.endTime)
            : props.form.startEndTime?.[1] || new Date()
        ]
      }
      if (value.timezoneId) {
        fields.timezoneId = value.timezoneId
      }
      suggestion.value = null
      emit('apply', fields)
    }

    const renderChange = (label: string, next: string, current?: string) => (
      <div class={styles.row}>
        <span class={styles.label}>{label}</span>
        <div class={styles.content}>
          <span class={styles.value}>{next}</span>
          {current && current !== next && (
            <span class={styles.current}>
              {t('project.workflow.ai_schedule_replaces', { value: current })}
            </span>
          )}
        </div>
      </div>
    )

    const renderSuggestion = (value: ScheduleSuggestion) => {
      if (value.question) {
        return (
          <div class={styles.card}>
            <div class={styles.question}>{value.question}</div>
            <div class={styles.hint}>
              {t('project.workflow.ai_schedule_question_hint')}
            </div>
          </div>
        )
      }
      const start = value.startTime || formTime(0) || ''
      const end = value.endTime || formTime(1) || ''
      const period = `${start} ~ ${end}`
      const currentPeriod =
        value.startTime || value.endTime
          ? `${formTime(0) || ''} ~ ${formTime(1) || ''}`
          : undefined
      return (
        <div class={styles.card}>
          {value.description && (
            <div class={styles.description}>{value.description}</div>
          )}
          {renderChange(
            t('project.workflow.timing'),
            value.crontab || '',
            props.form.crontab
          )}
          {(value.startTime || value.endTime) &&
            renderChange(
              t('project.workflow.start_and_stop_time'),
              period,
              currentPeriod
            )}
          {value.timezoneId &&
            renderChange(
              t('project.workflow.timezone'),
              value.timezoneId,
              props.form.timezoneId
            )}
          <div class={styles.row}>
            <span class={styles.label}>
              {t('project.workflow.next_five_execution_times')}
            </span>
            <span class={styles.times}>
              {value.nextTimes.length
                ? value.nextTimes.map((time) => <div>{time}</div>)
                : t('project.workflow.ai_schedule_no_time')}
            </span>
          </div>
          <NSpace justify='end' size='small'>
            <NButton size='small' onClick={() => (suggestion.value = null)}>
              {t('project.workflow.ai_schedule_discard')}
            </NButton>
            <NButton size='small' type='primary' onClick={apply}>
              {t('project.workflow.ai_schedule_apply')}
            </NButton>
          </NSpace>
        </div>
      )
    }

    return () => (
      <div class={styles.wrapper}>
        <NInputGroup>
          <NInput
            v-model:value={text.value}
            clearable
            maxlength={500}
            placeholder={t('project.workflow.ai_schedule_placeholder')}
            onKeydown={(event: KeyboardEvent) => {
              if (event.key === 'Enter' && !event.isComposing) {
                event.preventDefault()
                generate()
              }
            }}
          />
          <NButton
            type='primary'
            ghost
            loading={loading.value}
            disabled={!text.value.trim()}
            onClick={generate}
          >
            {t('project.workflow.ai_schedule_generate')}
          </NButton>
        </NInputGroup>
        {suggestion.value && renderSuggestion(suggestion.value)}
      </div>
    )
  }
})
