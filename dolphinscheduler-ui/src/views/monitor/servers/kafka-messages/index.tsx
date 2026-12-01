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

import { computed, defineComponent, onMounted, reactive, watch } from 'vue'
import {
  NAlert,
  NButton,
  NCard,
  NCollapse,
  NCollapseItem,
  NDataTable,
  NDatePicker,
  NEmpty,
  NInputNumber,
  NRadio,
  NRadioGroup,
  NSelect,
  NSpace,
  NSpin,
  NTag,
  NText
} from 'naive-ui'
import { format } from 'date-fns'
import { useI18n } from 'vue-i18n'
import {
  browseConnection,
  peekKafkaMessages,
  queryConnections
} from '@/service/modules/seatunnel-connections'
import type {
  BrowseNode,
  DescribedField,
  KafkaPeekPosition,
  KafkaPeekResult,
  KafkaPeekedMessage,
  SeatunnelConnection
} from '@/service/modules/seatunnel-connections/types'
import styles from './index.module.scss'

const MAX_MESSAGES = 5

const time = (
  value: number | null | undefined,
  pattern = 'yyyy-MM-dd HH:mm:ss'
) =>
  value === null || value === undefined || value < 0
    ? '-'
    : format(value, pattern)

/**
 * @return the value to show: an indented JSON, the text as it is
 */
const shown = (message: KafkaPeekedMessage) => {
  if (message.value === null) return 'null'
  if (message.format !== 'json' || message.truncated) return message.value
  try {
    return JSON.stringify(JSON.parse(message.value), null, 2)
  } catch (e) {
    return message.value
  }
}

/**
 * At most five messages of a Kafka topic, to see their structure: read from the latest, the earliest, a time or an
 * offset of a partition, with the personal data masked. No offset is committed.
 */
const kafkaMessages = defineComponent({
  name: 'monitor-kafka-messages',
  setup() {
    const { t } = useI18n()
    const state = reactive({
      connections: [] as SeatunnelConnection[],
      connectionsLoaded: false,
      connKey: null as string | null,
      topics: [] as BrowseNode[],
      topicsLoading: false,
      topic: null as string | null,
      position: 'LATEST' as KafkaPeekPosition,
      timestamp: null as number | null,
      partition: null as number | null,
      offset: null as number | null,
      count: MAX_MESSAGES,
      loading: false,
      result: null as KafkaPeekResult | null
    })

    onMounted(async () => {
      try {
        state.connections = (await queryConnections()).filter(
          (connection) => connection.type === 'KAFKA'
        )
        if (state.connections.length === 1) {
          state.connKey = state.connections[0].connKey
        }
      } finally {
        state.connectionsLoaded = true
      }
    })

    watch(
      () => state.connKey,
      async (connKey) => {
        state.topics = []
        state.topic = null
        state.result = null
        if (!connKey) return
        state.topicsLoading = true
        try {
          state.topics = await browseConnection(connKey, '')
        } catch (e) {
          // the topic can still be typed
          state.topics = []
        } finally {
          state.topicsLoading = false
        }
      }
    )

    watch(
      () => state.topic,
      () => {
        state.result = null
        state.partition = null
        state.offset = null
      }
    )

    const topicOptions = computed(() =>
      state.topics.map((topic) => ({
        label: topic.name,
        value: topic.path,
        earliest: topic.earliest
      }))
    )

    // the partitions known from the last query of the topic
    const ranges = computed(() =>
      state.result && state.result.topic === state.topic
        ? state.result.ranges
        : []
    )
    const range = computed(() =>
      ranges.value.find((item) => item.partition === state.partition)
    )

    const ready = computed(
      () =>
        !!state.connKey &&
        !!state.topic &&
        (state.position !== 'TIMESTAMP' || !!state.timestamp) &&
        (state.position !== 'OFFSET' ||
          (state.partition !== null && state.offset !== null))
    )

    const query = async () => {
      if (!ready.value || !state.connKey || !state.topic) return
      state.loading = true
      try {
        state.result = await peekKafkaMessages(state.connKey, {
          topic: state.topic,
          position: state.position,
          timestamp:
            state.position === 'TIMESTAMP'
              ? state.timestamp ?? undefined
              : undefined,
          partition:
            state.position === 'OFFSET'
              ? state.partition ?? undefined
              : undefined,
          offset:
            state.position === 'OFFSET' ? state.offset ?? undefined : undefined,
          count: state.count
        })
      } finally {
        state.loading = false
      }
    }

    const copy = async (text: string) => {
      try {
        await navigator.clipboard.writeText(text)
        window.$message.success(t('monitor.kafka_messages.copied'))
      } catch (e) {
        window.$message.error(String(e))
      }
    }

    return {
      t,
      state,
      topicOptions,
      ranges,
      range,
      ready,
      query,
      copy
    }
  },
  render() {
    const { t, state } = this
    const result = state.result
    const positions: KafkaPeekPosition[] = [
      'LATEST',
      'EARLIEST',
      'TIMESTAMP',
      'OFFSET'
    ]

    const filters = (
      <NCard size='small'>
        <NSpace vertical size={12}>
          {state.connectionsLoaded && !state.connections.length ? (
            <NAlert type='warning'>
              {t('monitor.kafka_messages.no_connection')}
            </NAlert>
          ) : null}
          <NSpace align='center' size={12}>
            <NSelect
              style={{ width: '220px' }}
              placeholder={t('monitor.kafka_messages.connection_placeholder')}
              options={state.connections.map((connection) => ({
                label: connection.name || connection.connKey,
                value: connection.connKey
              }))}
              value={state.connKey}
              onUpdateValue={(value: string | null) => (state.connKey = value)}
              filterable
            />
            <NSelect
              style={{ width: '360px' }}
              placeholder={t('monitor.kafka_messages.topic_placeholder')}
              options={this.topicOptions}
              value={state.topic}
              loading={state.topicsLoading}
              disabled={!state.connKey}
              onUpdateValue={(value: string | null) => (state.topic = value)}
              filterable
              tag
              clearable
              renderLabel={(option: any) => (
                <span>
                  {option.label}
                  {option.earliest && option.earliest > 0 ? (
                    <span class={styles.hint} style='margin-left: 8px'>
                      {t('monitor.kafka_messages.earliest_message', {
                        time: time(option.earliest, 'yyyy-MM-dd HH:mm')
                      })}
                    </span>
                  ) : null}
                </span>
              )}
            />
          </NSpace>
          <NSpace align='center' size={12}>
            <span>{t('monitor.kafka_messages.position')}</span>
            <NRadioGroup
              value={state.position}
              onUpdateValue={(value: KafkaPeekPosition) =>
                (state.position = value)
              }
            >
              <NSpace>
                {positions.map((position) => (
                  <NRadio value={position}>
                    {t('monitor.kafka_messages.' + position.toLowerCase())}
                  </NRadio>
                ))}
              </NSpace>
            </NRadioGroup>
            {state.position === 'TIMESTAMP' ? (
              <NDatePicker
                type='datetime'
                clearable
                style={{ width: '220px' }}
                placeholder={t('monitor.kafka_messages.time_placeholder')}
                value={state.timestamp}
                onUpdateValue={(value: number | null) =>
                  (state.timestamp = value)
                }
              />
            ) : null}
            {state.position === 'OFFSET' ? (
              <NSpace align='center' size={8}>
                {this.ranges.length ? (
                  <NSelect
                    style={{ width: '120px' }}
                    placeholder={t(
                      'monitor.kafka_messages.partition_placeholder'
                    )}
                    options={this.ranges.map((item) => ({
                      label: String(item.partition),
                      value: item.partition
                    }))}
                    value={state.partition}
                    onUpdateValue={(value: number | null) =>
                      (state.partition = value)
                    }
                  />
                ) : (
                  <NInputNumber
                    style={{ width: '120px' }}
                    min={0}
                    placeholder={t(
                      'monitor.kafka_messages.partition_placeholder'
                    )}
                    value={state.partition}
                    onUpdateValue={(value: number | null) =>
                      (state.partition = value)
                    }
                  />
                )}
                <NInputNumber
                  style={{ width: '180px' }}
                  min={0}
                  placeholder={t('monitor.kafka_messages.offset_placeholder')}
                  value={state.offset}
                  onUpdateValue={(value: number | null) =>
                    (state.offset = value)
                  }
                />
                {this.range ? (
                  <span class={styles.hint}>
                    {this.range.end > this.range.earliest
                      ? t('monitor.kafka_messages.offset_range', {
                          first: this.range.earliest,
                          last: this.range.end - 1
                        })
                      : t('monitor.kafka_messages.offset_empty')}
                  </span>
                ) : null}
              </NSpace>
            ) : null}
            <span>{t('monitor.kafka_messages.count')}</span>
            <NInputNumber
              style={{ width: '90px' }}
              min={1}
              max={MAX_MESSAGES}
              value={state.count}
              onUpdateValue={(value: number | null) =>
                (state.count = Math.max(1, Math.min(MAX_MESSAGES, value || 1)))
              }
            />
            <NButton
              type='primary'
              loading={state.loading}
              disabled={!this.ready}
              onClick={() => this.query()}
            >
              {t('monitor.kafka_messages.query')}
            </NButton>
          </NSpace>
          <span class={styles.hint}>{t('monitor.kafka_messages.tips')}</span>
        </NSpace>
      </NCard>
    )

    if (!result) {
      return (
        <NSpace vertical size={16}>
          {filters}
          {state.loading ? (
            <NSpin>
              <div style={{ height: '120px' }} />
            </NSpin>
          ) : null}
        </NSpace>
      )
    }

    const fieldColumns = [
      { title: t('monitor.kafka_messages.field_name'), key: 'name' },
      {
        title: t('monitor.kafka_messages.field_type'),
        key: 'type',
        width: 160
      },
      {
        title: t('monitor.kafka_messages.field_nullable'),
        key: 'nullable',
        width: 90,
        render: (field: DescribedField) =>
          field.nullable
            ? t('monitor.kafka_messages.yes')
            : t('monitor.kafka_messages.no')
      },
      {
        title: t('monitor.kafka_messages.field_sample'),
        key: 'sample',
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.kafka_messages.field_note'),
        key: 'note',
        ellipsis: { tooltip: true }
      }
    ]

    const renderMessage = (message: KafkaPeekedMessage) => {
      const value = shown(message)
      return (
        <NCard size='small'>
          {{
            header: () => (
              <span class={styles['message-title']}>
                {t('monitor.kafka_messages.message_title', {
                  partition: message.partition,
                  offset: message.offset,
                  time: time(message.timestamp),
                  type: message.timestampType || '-'
                })}
              </span>
            ),
            'header-extra': () => (
              <NSpace size={8} align='center'>
                <NTag size='small' bordered={false}>
                  {message.format}
                </NTag>
                <span class={styles.hint}>
                  {t('monitor.kafka_messages.value_bytes', {
                    n: message.valueBytes.toLocaleString()
                  })}
                </span>
                <NButton size='tiny' secondary onClick={() => this.copy(value)}>
                  {t('monitor.kafka_messages.copy')}
                </NButton>
              </NSpace>
            ),
            default: () => (
              <NSpace vertical size={8}>
                <NSpace size={8} align='center'>
                  <span class={styles.label}>
                    {t('monitor.kafka_messages.key')}
                  </span>
                  <code>{message.key === null ? 'null' : message.key}</code>
                </NSpace>
                {Object.keys(message.headers || {}).length ? (
                  <NSpace size={8} align='center'>
                    <span class={styles.label}>
                      {t('monitor.kafka_messages.headers')}
                    </span>
                    {Object.entries(message.headers).map(([name, header]) => (
                      <NTag size='small' bordered={false}>
                        {`${name}: ${header ?? 'null'}`}
                      </NTag>
                    ))}
                  </NSpace>
                ) : null}
                {message.format === 'binary' ? (
                  <NText type='warning'>
                    {t('monitor.kafka_messages.binary')}
                  </NText>
                ) : message.truncated ? (
                  <NText type='warning'>
                    {t('monitor.kafka_messages.truncated')}
                  </NText>
                ) : null}
                <pre class={styles.value}>{value}</pre>
              </NSpace>
            )
          }}
        </NCard>
      )
    }

    return (
      <NSpace vertical size={16}>
        {filters}
        <NSpin show={state.loading}>
          <NSpace vertical size={16}>
            <NCard size='small'>
              <NSpace vertical size={8}>
                <span>
                  {t('monitor.kafka_messages.summary', {
                    topic: result.topic,
                    partitions: result.partitions,
                    n: result.messages.length
                  })}
                </span>
                {result.note ? (
                  <NAlert type='info' showIcon={false}>
                    {result.note}
                  </NAlert>
                ) : null}
                <NCollapse>
                  <NCollapseItem
                    title={t('monitor.kafka_messages.ranges')}
                    name='ranges'
                  >
                    <NDataTable
                      size='small'
                      maxHeight={240}
                      data={result.ranges}
                      columns={[
                        {
                          title: t('monitor.kafka_messages.partition'),
                          key: 'partition',
                          width: 100
                        },
                        {
                          title: t('monitor.kafka_messages.range_earliest'),
                          key: 'earliest'
                        },
                        {
                          title: t('monitor.kafka_messages.range_end'),
                          key: 'end'
                        },
                        {
                          title: t('monitor.kafka_messages.range_count'),
                          key: 'count',
                          render: (row: { earliest: number; end: number }) =>
                            (row.end - row.earliest).toLocaleString()
                        }
                      ]}
                    />
                  </NCollapseItem>
                </NCollapse>
              </NSpace>
            </NCard>
            <NCard size='small' title={t('monitor.kafka_messages.fields')}>
              {result.fields.length ? (
                <NDataTable
                  size='small'
                  maxHeight={360}
                  data={result.fields}
                  columns={fieldColumns}
                />
              ) : (
                <span class={styles.hint}>
                  {t('monitor.kafka_messages.no_fields')}
                </span>
              )}
            </NCard>
            <NCard size='small' title={t('monitor.kafka_messages.messages')}>
              {result.messages.length ? (
                <NSpace vertical size={12}>
                  {result.messages.map(renderMessage)}
                </NSpace>
              ) : (
                <NEmpty description={t('monitor.kafka_messages.no_messages')} />
              )}
            </NCard>
          </NSpace>
        </NSpin>
      </NSpace>
    )
  }
})

export default kafkaMessages
