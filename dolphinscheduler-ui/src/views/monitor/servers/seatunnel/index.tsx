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

import { defineComponent, onMounted, onUnmounted, toRefs, h } from 'vue'
import {
  NButton,
  NCard,
  NDataTable,
  NGi,
  NGrid,
  NIcon,
  NProgress,
  NSpace,
  NSpin,
  NStatistic,
  NTag,
  NTooltip
} from 'naive-ui'
import { SyncOutlined, ExclamationCircleOutlined } from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import Result from '@/components/result'
import { useSeatunnel } from './use-seatunnel'
import styles from './index.module.scss'
import type {
  SeatunnelJob,
  SeatunnelNode
} from '@/service/modules/monitor/types'

const REFRESH_MILLIS = 30000

// The active master first, then the masters, the workers, the offline nodes
const rank = (node: SeatunnelNode) =>
  !node.online ? 3 : node.active ? 0 : node.role === 'WORKER' ? 2 : 1

const seatunnel = defineComponent({
  name: 'monitor-seatunnel',
  setup() {
    const { t } = useI18n()
    const { variables, getCluster } = useSeatunnel()
    let timer: ReturnType<typeof setInterval> | undefined

    onMounted(() => {
      getCluster()
      timer = setInterval(getCluster, REFRESH_MILLIS)
    })

    onUnmounted(() => {
      timer && clearInterval(timer)
    })

    return { t, ...toRefs(variables), getCluster }
  },
  render() {
    const { t, cluster, loading, getCluster } = this

    const refreshButton = (
      <NButton size='small' loading={loading} onClick={() => getCluster()}>
        {{
          icon: () => <NIcon>{h(SyncOutlined)}</NIcon>,
          default: () => t('monitor.seatunnel.refresh')
        }}
      </NButton>
    )

    if (!cluster) {
      return (
        <NSpin show={true}>
          <div style={{ height: '300px' }} />
        </NSpin>
      )
    }
    if (!cluster.configured || !cluster.overview) {
      return (
        <NSpace vertical align='center'>
          <Result
            title={
              cluster.configured
                ? t('monitor.seatunnel.unreachable_title')
                : t('monitor.seatunnel.not_configured_title')
            }
            description={
              cluster.configured
                ? cluster.message
                : t('monitor.seatunnel.not_configured_desc')
            }
            status={cluster.configured ? 'error' : 'info'}
            size={'medium'}
          />
          {refreshButton}
        </NSpace>
      )
    }

    const overview = cluster.overview
    const nodes = [...cluster.nodes].sort((a, b) => rank(a) - rank(b))

    const roleTags = (node: SeatunnelNode) => {
      if (!node.online) {
        const role =
          node.role === 'MASTER'
            ? t('monitor.seatunnel.role_master')
            : node.role === 'WORKER'
            ? t('monitor.seatunnel.role_worker')
            : t('monitor.seatunnel.role_unknown')
        return [
          <NTag>{role}</NTag>,
          <NTag type='error'>{t('monitor.seatunnel.offline')}</NTag>
        ]
      }
      if (node.active) {
        return [
          <NTag type='success' strong>
            {t('monitor.seatunnel.active_master')}
          </NTag>
        ]
      }
      if (node.role === 'MASTER') {
        return [
          <NTag type='info'>{t('monitor.seatunnel.standby_master')}</NTag>
        ]
      }
      return [
        <NTag>
          {node.role === 'WORKER'
            ? t('monitor.seatunnel.role_worker')
            : t('monitor.seatunnel.role_unknown')}
        </NTag>
      ]
    }

    // green below 70 %, orange below 90 %, red above
    const usage = (label: string, value?: number) => {
      const percentage = value === undefined || value === null ? 0 : value
      const color =
        percentage < 70 ? '#18a058' : percentage < 90 ? '#f0a020' : '#d03050'
      return (
        <div class={styles.usage}>
          <NProgress
            type='dashboard'
            gap-position='bottom'
            percentage={Math.min(100, Math.round(percentage * 100) / 100)}
            color={color}
            stroke-width={10}
          >
            {value === undefined || value === null
              ? '-'
              : `${percentage.toFixed(2)}%`}
          </NProgress>
          <span>{label}</span>
        </div>
      )
    }

    const fact = (label: string, value: any) => [
      <span>{label}</span>,
      <span>{value === undefined || value === null ? '-' : value}</span>
    ]

    const renderNode = (node: SeatunnelNode) => (
      <NCard
        size='small'
        title={`${node.host}:${node.port}`}
        segmented={{ content: true }}
      >
        {{
          'header-extra': () => <NSpace size={4}>{roleTags(node)}</NSpace>,
          default: () =>
            node.online ? (
              <NSpace vertical>
                <NGrid x-gap='8' cols='2'>
                  <NGi>
                    {usage(
                      t('monitor.seatunnel.system_cpu'),
                      node.systemCpuLoad
                    )}
                  </NGi>
                  <NGi>
                    {usage(t('monitor.seatunnel.heap_usage'), node.heapUsage)}
                  </NGi>
                </NGrid>
                <div class={styles.facts}>
                  {fact(
                    t('monitor.seatunnel.process_cpu'),
                    node.processCpuLoad === undefined
                      ? undefined
                      : `${node.processCpuLoad.toFixed(2)}%`
                  )}
                  {fact(
                    t('monitor.seatunnel.heap'),
                    `${node.heapUsed ?? '-'} / ${node.heapMax ?? '-'}`
                  )}
                  {fact(
                    t('monitor.seatunnel.physical_memory'),
                    `${node.physicalMemoryFree ?? '-'} / ${
                      node.physicalMemoryTotal ?? '-'
                    }`
                  )}
                  {fact(t('monitor.seatunnel.threads'), node.threads)}
                  {fact(t('monitor.seatunnel.processors'), node.processors)}
                </div>
              </NSpace>
            ) : (
              <div class={styles.offline}>
                {t('monitor.seatunnel.offline_desc')}
              </div>
            )
        }}
      </NCard>
    )

    const restored = (job: SeatunnelJob) =>
      job.startTime && job.createTime && job.startTime > job.createTime

    const columns = [
      {
        title: t('monitor.seatunnel.job_name'),
        key: 'jobName',
        ellipsis: { tooltip: true }
      },
      { title: t('monitor.seatunnel.job_id'), key: 'jobId', width: 190 },
      {
        title: t('monitor.seatunnel.job_status'),
        key: 'jobStatus',
        width: 110,
        render: (job: SeatunnelJob) => (
          <NTag
            size='small'
            type={job.jobStatus === 'RUNNING' ? 'success' : 'warning'}
          >
            {job.jobStatus}
          </NTag>
        )
      },
      {
        title: t('monitor.seatunnel.create_time'),
        key: 'createTime',
        width: 170
      },
      {
        title: t('monitor.seatunnel.start_time'),
        key: 'startTime',
        width: 190,
        render: (job: SeatunnelJob) =>
          restored(job) ? (
            <NTooltip>
              {{
                trigger: () => (
                  <NSpace size={4} align='center' wrap={false}>
                    <span>{job.startTime}</span>
                    <NIcon color='#f0a020'>
                      {h(ExclamationCircleOutlined)}
                    </NIcon>
                  </NSpace>
                ),
                default: () =>
                  t('monitor.seatunnel.restored', {
                    start: job.startTime,
                    create: job.createTime
                  })
              }}
            </NTooltip>
          ) : (
            job.startTime
          )
      },
      {
        title: t('monitor.seatunnel.read_count'),
        key: 'readCount',
        width: 100
      },
      {
        title: t('monitor.seatunnel.write_count'),
        key: 'writeCount',
        width: 100
      },
      {
        title: t('monitor.seatunnel.committed_count'),
        key: 'committedCount',
        width: 100
      }
    ]

    return (
      <NSpace vertical size={16}>
        <NCard size='small'>
          <NSpace justify='space-between' align='center'>
            <NSpace align='center'>
              <span>{t('monitor.seatunnel.active_master')}:</span>
              {cluster.activeMaster ? (
                <NTag type='success' strong>
                  {cluster.activeMaster}
                </NTag>
              ) : (
                <NTag type='error'>
                  {t('monitor.seatunnel.no_active_master')}
                </NTag>
              )}
              <span class={styles.hint}>
                {`${t('monitor.seatunnel.answered_by')}: ${
                  cluster.answeredBy ?? '-'
                } · ${t('monitor.seatunnel.queried_at')}: ${new Date(
                  cluster.queriedAt
                ).toLocaleTimeString()}`}
              </span>
            </NSpace>
            {refreshButton}
          </NSpace>
          <NSpace align='center' style={{ marginTop: '8px' }} size={6}>
            <span class={styles.hint}>
              {t('monitor.seatunnel.rest_addresses')}:
            </span>
            {cluster.endpoints.map((endpoint) =>
              endpoint.reachable ? (
                <NTag size='small' type='success' bordered={false}>
                  {endpoint.url}
                </NTag>
              ) : (
                <NTooltip>
                  {{
                    trigger: () => (
                      <NTag size='small' type='error' bordered={false}>
                        {endpoint.url}
                      </NTag>
                    ),
                    default: () => endpoint.error
                  }}
                </NTooltip>
              )
            )}
          </NSpace>
        </NCard>

        <NCard size='small' title={t('monitor.seatunnel.overview')}>
          <NGrid cols='8' x-gap='12' responsive='screen' item-responsive>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.version')}
                value={overview.version ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.slots')}
                value={`${overview.unassignedSlot ?? '-'} / ${
                  overview.totalSlot ?? '-'
                }`}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.workers')}
                value={overview.workers ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.running_jobs_count')}
                value={overview.runningJobs ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.pending_jobs')}
                value={overview.pendingJobs ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.finished_jobs')}
                value={overview.finishedJobs ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.failed_jobs')}
                value={overview.failedJobs ?? '-'}
              />
            </NGi>
            <NGi span='4 m:1'>
              <NStatistic
                label={t('monitor.seatunnel.cancelled_jobs')}
                value={overview.cancelledJobs ?? '-'}
              />
            </NGi>
          </NGrid>
        </NCard>

        <NCard size='small' title={t('monitor.seatunnel.nodes')}>
          {{
            'header-extra': () =>
              cluster.rolesFromConfig ? (
                <span class={styles.hint}>
                  {t('monitor.seatunnel.roles_from_config')}
                </span>
              ) : null,
            default: () => (
              <NGrid
                cols='1 l:2 xl:3'
                x-gap='12'
                y-gap='12'
                responsive='screen'
              >
                {nodes.map((node) => (
                  <NGi>{renderNode(node)}</NGi>
                ))}
              </NGrid>
            )
          }}
        </NCard>

        <NCard size='small' title={t('monitor.seatunnel.running_jobs')}>
          <NDataTable
            columns={columns}
            data={cluster.runningJobs}
            size='small'
            rowKey={(job: SeatunnelJob) => job.jobId}
            v-slots={{ empty: () => t('monitor.seatunnel.no_running_jobs') }}
          />
        </NCard>
      </NSpace>
    )
  }
})

export default seatunnel
