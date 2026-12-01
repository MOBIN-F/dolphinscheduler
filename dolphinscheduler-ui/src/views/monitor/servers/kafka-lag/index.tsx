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
  h,
  onMounted,
  onUnmounted,
  ref,
  toRefs,
  watch
} from 'vue'
import { useRouter } from 'vue-router'
import {
  NButton,
  NCard,
  NDataTable,
  NGi,
  NGrid,
  NIcon,
  NInput,
  NSpace,
  NStatistic,
  NSwitch,
  NTag,
  NTooltip
} from 'naive-ui'
import { ExclamationCircleOutlined, SyncOutlined } from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import { useKafkaLag } from './use-kafka-lag'
import KafkaStartModal from '@/components/seatunnel/kafka-start-modal'
import styles from './index.module.scss'
import type { DataTableColumns } from 'naive-ui'
import type {
  KafkaLag,
  KafkaPartitionLag
} from '@/service/modules/monitor/types'

const REFRESH_MILLIS = 30000

const number = (value?: number | null) =>
  value === undefined || value === null ? '-' : value.toLocaleString()

const kafkaLag = defineComponent({
  name: 'monitor-kafka-lag',
  setup() {
    const { t } = useI18n()
    const router = useRouter()
    const { variables, getLags } = useKafkaLag()
    let timer: ReturnType<typeof setInterval> | undefined

    onMounted(() => {
      getLags()
      timer = setInterval(getLags, REFRESH_MILLIS)
    })

    onUnmounted(() => {
      timer && clearInterval(timer)
    })

    watch(
      () => variables.onlyRunning,
      () => getLags()
    )

    const shown = computed(() => {
      const search = variables.search.trim().toLowerCase()
      if (!search) return variables.rows
      return variables.rows.filter((row) =>
        [row.taskName, row.topics, row.consumerGroup, row.projectName]
          .filter(Boolean)
          .some((value) => (value as string).toLowerCase().includes(search))
      )
    })

    const openWorkflow = (row: KafkaLag) => {
      if (row.workflowCode) {
        router.push(
          `/projects/${row.projectCode}/workflow/definitions/${row.workflowCode}`
        )
      }
    }

    // the start position of the consumer group of a task
    const startTarget = ref<KafkaLag | null>(null)

    return {
      t,
      ...toRefs(variables),
      getLags,
      shown,
      openWorkflow,
      startTarget
    }
  },
  render() {
    const { t, shown, loading, getLags, openWorkflow } = this

    const lagCell = (row: KafkaLag) => {
      if (row.status !== 'OK') {
        const label =
          row.status === 'NOT_COMMITTED'
            ? t('monitor.kafka_lag.not_committed')
            : row.status === 'UNKNOWN'
            ? t('monitor.kafka_lag.unknown')
            : t('monitor.kafka_lag.error')
        return (
          <NTooltip style={{ maxWidth: '420px' }}>
            {{
              trigger: () => (
                <NTag size='small' type='error' bordered={false}>
                  {label}
                </NTag>
              ),
              default: () => row.message
            }}
          </NTooltip>
        )
      }
      const growing = (row.lagChange ?? 0) > 0 && (row.totalLag ?? 0) > 0
      const cls =
        row.totalLag === 0 ? styles.ok : growing ? styles.growing : undefined
      return (
        <NSpace size={4} align='center' wrap={false}>
          <span class={cls}>{number(row.totalLag)}</span>
          {row.message && (
            <NTooltip style={{ maxWidth: '420px' }}>
              {{
                trigger: () => (
                  <NIcon color='#f0a020'>{h(ExclamationCircleOutlined)}</NIcon>
                ),
                default: () => row.message
              }}
            </NTooltip>
          )}
        </NSpace>
      )
    }

    const changeCell = (row: KafkaLag) => {
      if (row.lagChange === undefined || row.lagChange === null) return '-'
      if (row.lagChange === 0) return '0'
      return (
        <span class={row.lagChange > 0 ? styles.growing : styles.ok}>
          {`${row.lagChange > 0 ? '↑' : '↓'} ${number(
            Math.abs(row.lagChange)
          )}`}
        </span>
      )
    }

    const stateCell = (row: KafkaLag) => {
      if (!row.lastRunState) {
        return (
          <NTag size='small' bordered={false}>
            {t('monitor.kafka_lag.never_run')}
          </NTag>
        )
      }
      const running = row.lastRunState === 'RUNNING_EXECUTION'
      return (
        <NTag
          size='small'
          type={running ? 'success' : 'default'}
          bordered={false}
        >
          {row.lastRunState}
        </NTag>
      )
    }

    const partitionColumns: DataTableColumns<KafkaPartitionLag> = [
      { title: 'Topic', key: 'topic' },
      { title: t('monitor.kafka_lag.partition'), key: 'partition', width: 80 },
      {
        title: t('monitor.kafka_lag.end_offset'),
        key: 'endOffset',
        render: (p) => number(p.endOffset)
      },
      {
        title: t('monitor.kafka_lag.committed_offset'),
        key: 'committedOffset',
        render: (p) =>
          p.committedOffset === undefined || p.committedOffset === null
            ? t('monitor.kafka_lag.not_committed')
            : number(p.committedOffset)
      },
      {
        title: 'Lag',
        key: 'lag',
        render: (p) =>
          p.lag === undefined || p.lag === null ? '-' : number(p.lag)
      }
    ]

    const columns: DataTableColumns<KafkaLag> = [
      {
        type: 'expand',
        expandable: (row) => row.partitionLags.length > 0,
        renderExpand: (row) => (
          <NDataTable
            size='small'
            columns={partitionColumns}
            data={row.partitionLags}
            rowKey={(p: KafkaPartitionLag) => `${p.topic}-${p.partition}`}
            maxHeight={300}
          />
        )
      },
      {
        title: t('monitor.kafka_lag.task_name'),
        key: 'taskName',
        width: 180,
        ellipsis: { tooltip: true },
        render: (row) =>
          row.workflowCode ? (
            <span class={styles.link} onClick={() => openWorkflow(row)}>
              {row.taskName}
            </span>
          ) : (
            row.taskName
          )
      },
      {
        title: t('monitor.kafka_lag.project'),
        key: 'projectName',
        width: 100,
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.kafka_lag.state'),
        key: 'lastRunState',
        width: 140,
        render: stateCell
      },
      {
        title: t('monitor.kafka_lag.consumer_group'),
        key: 'consumerGroup',
        width: 160,
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.kafka_lag.topics'),
        key: 'topics',
        width: 140,
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.kafka_lag.connection'),
        key: 'connKey',
        width: 120,
        ellipsis: { tooltip: true },
        render: (row) => row.connKey || row.address || '-'
      },
      {
        title: t('monitor.kafka_lag.lag'),
        key: 'totalLag',
        width: 110,
        sorter: (a, b) => (a.totalLag ?? -1) - (b.totalLag ?? -1),
        render: lagCell
      },
      {
        title: t('monitor.kafka_lag.lag_change'),
        key: 'lagChange',
        width: 90,
        render: changeCell
      },
      {
        title: t('monitor.kafka_lag.consume_rate'),
        key: 'consumeRate',
        width: 100,
        render: (row) =>
          row.consumeRate === undefined || row.consumeRate === null
            ? '-'
            : `${row.consumeRate.toFixed(1)} ${t(
                'monitor.kafka_lag.per_second'
              )}`
      },
      {
        title: t('monitor.kafka_lag.committed_partitions'),
        key: 'committedPartitions',
        width: 100,
        render: (row) =>
          row.status === 'OK' || row.status === 'NOT_COMMITTED'
            ? `${row.committedPartitions} / ${row.partitions}`
            : '-'
      },
      {
        title: t('monitor.kafka_lag.operation'),
        key: 'operation',
        width: 110,
        fixed: 'right',
        render: (row) =>
          row.taskCode && row.projectCode ? (
            <NButton
              size='tiny'
              secondary
              onClick={() => (this.startTarget = row)}
            >
              {t('project.kafka_start.button')}
            </NButton>
          ) : null
      }
    ]

    const running = shown.filter(
      (row) => row.lastRunState === 'RUNNING_EXECUTION'
    ).length
    // a group read by more than one task is counted once
    const counted = new Map<string, number>()
    shown.forEach((row) =>
      counted.set(
        `${row.connKey || row.address}|${row.consumerGroup}|${row.topics}`,
        row.totalLag ?? 0
      )
    )
    const total = [...counted.values()].reduce((sum, lag) => sum + lag, 0)
    const growing = shown.filter(
      (row) => (row.lagChange ?? 0) > 0 && (row.totalLag ?? 0) > 0
    ).length
    const sampledAt = shown.length ? shown[0].sampledAt : undefined

    return (
      <NSpace vertical size={16}>
        <NCard size='small'>
          <NSpace justify='space-between' align='center'>
            <NSpace align='center'>
              <NSwitch v-model:value={this.onlyRunning} />
              <span>{t('monitor.kafka_lag.only_running')}</span>
              <NInput
                v-model:value={this.search}
                clearable
                size='small'
                style={{ width: '280px' }}
                placeholder={t('monitor.kafka_lag.search')}
              />
            </NSpace>
            <NSpace align='center'>
              {sampledAt && (
                <span class={styles.hint}>
                  {`${t('monitor.kafka_lag.sampled_at')}: ${new Date(
                    sampledAt
                  ).toLocaleTimeString()}`}
                </span>
              )}
              <NButton size='small' loading={loading} onClick={() => getLags()}>
                {{
                  icon: () => <NIcon>{h(SyncOutlined)}</NIcon>,
                  default: () => t('monitor.kafka_lag.refresh')
                }}
              </NButton>
            </NSpace>
          </NSpace>
        </NCard>

        <NCard size='small'>
          <NGrid cols='4' x-gap='12'>
            <NGi>
              <NStatistic
                label={t('monitor.kafka_lag.tasks')}
                value={shown.length}
              />
            </NGi>
            <NGi>
              <NStatistic
                label={t('monitor.kafka_lag.running_tasks')}
                value={running}
              />
            </NGi>
            <NGi>
              <NStatistic
                label={t('monitor.kafka_lag.total_lag')}
                value={number(total)}
              />
            </NGi>
            <NGi>
              <NStatistic
                label={t('monitor.kafka_lag.growing')}
                value={growing}
              />
            </NGi>
          </NGrid>
        </NCard>

        <NCard size='small'>
          <NSpace vertical>
            <span class={styles.hint}>{t('monitor.kafka_lag.hint')}</span>
            <NDataTable
              columns={columns}
              data={shown}
              loading={loading && !this.loaded}
              rowKey={(row: KafkaLag) =>
                `${row.taskCode}-${row.consumerGroup}-${row.topics}`
              }
              size='small'
              scrollX={1280}
              v-slots={{
                empty: () =>
                  this.onlyRunning
                    ? t('monitor.kafka_lag.no_running')
                    : t('monitor.kafka_lag.no_data')
              }}
            />
          </NSpace>
        </NCard>
        {this.startTarget ? (
          <KafkaStartModal
            show={!!this.startTarget}
            onUpdate:show={(value: boolean) => {
              if (!value) this.startTarget = null
            }}
            projectCode={this.startTarget.projectCode}
            taskCode={this.startTarget.taskCode}
            onApplied={() => getLags()}
          />
        ) : null}
      </NSpace>
    )
  }
})

export default kafkaLag
