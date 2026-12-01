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
import { NAlert, NDivider, NModal, NSpace, NSpin, NText } from 'naive-ui'
import { queryKafkaStartStatus } from '@/service/modules/seatunnel-kafka-offsets'
import type { KafkaStartStatus } from '@/service/modules/seatunnel-kafka-offsets/types'
import KafkaStartPosition, {
  KafkaStartState,
  KafkaStartValue
} from './kafka-start-position'

/**
 * The start position of the Kafka sources of a task in a dialog: the state of their consumer groups, and the
 * position set once in the groups
 */
export default defineComponent({
  name: 'KafkaStartModal',
  props: {
    show: {
      type: Boolean as PropType<boolean>,
      default: false
    },
    projectCode: {
      type: Number as PropType<number>,
      required: true as const
    },
    taskCode: {
      type: Number as PropType<number>,
      required: true as const
    }
  },
  emits: ['update:show', 'applied'],
  setup(props, { emit }) {
    const { t } = useI18n()
    const statuses = ref<KafkaStartStatus[]>([])
    const values = ref<KafkaStartValue[]>([])
    const loading = ref(false)
    const failed = ref(false)

    const load = async () => {
      loading.value = true
      failed.value = false
      try {
        const result = await queryKafkaStartStatus(
          props.projectCode,
          props.taskCode
        )
        statuses.value = result
        // a new group starts from the latest messages, an expired one from the earliest kept
        values.value = result.map((status) => ({
          kind: status.expired ? 'EARLIEST' : 'LATEST',
          timestamp: null
        }))
      } catch (e) {
        statuses.value = []
        failed.value = true
      } finally {
        loading.value = false
      }
    }

    watch(
      () => props.show,
      (show) => {
        if (show) load()
      },
      { immediate: true }
    )

    return () => (
      <NModal
        show={props.show}
        onUpdateShow={(value: boolean) => emit('update:show', value)}
        preset='card'
        closable
        closeOnEsc
        style={{ width: 'min(820px, 92vw)' }}
        title={t('project.kafka_start.title')}
        segmented={{ content: true }}
      >
        {{
          'header-extra': () => (
            <NText depth={3} style='font-size: 12px'>
              {t('project.kafka_start.based_on_saved')}
            </NText>
          ),
          default: () => (
            <NSpin show={loading.value}>
              {!loading.value && !statuses.value.length ? (
                <NAlert
                  type={failed.value ? 'warning' : 'info'}
                  showIcon={false}
                >
                  {t(
                    failed.value
                      ? 'project.kafka_start.load_failed'
                      : 'project.kafka_start.no_source'
                  )}
                </NAlert>
              ) : (
                <NSpace vertical>
                  {statuses.value.map((status, index) => (
                    <div>
                      {index > 0 ? <NDivider /> : null}
                      <NSpace vertical size='small'>
                        {statuses.value.length > 1 ? (
                          <NText strong>{'Kafka #' + (index + 1)}</NText>
                        ) : null}
                        <KafkaStartState status={status} />
                        <KafkaStartPosition
                          projectCode={props.projectCode}
                          status={status}
                          applyButton
                          value={values.value[index]}
                          onUpdate:value={(value: KafkaStartValue) =>
                            (values.value[index] = value)
                          }
                          onApplied={() => {
                            emit('applied')
                            load()
                          }}
                        />
                      </NSpace>
                    </div>
                  ))}
                </NSpace>
              )}
            </NSpin>
          )
        }}
      </NModal>
    )
  }
})
