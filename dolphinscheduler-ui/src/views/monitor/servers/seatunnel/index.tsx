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
  onMounted,
  onUnmounted,
  toRefs,
  h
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
  NModal,
  NAlert,
  NPopconfirm,
  NProgress,
  NSelect,
  NSpace,
  NSpin,
  NStatistic,
  NTag,
  NTooltip
} from 'naive-ui'
import {
  SyncOutlined,
  ExclamationCircleOutlined,
  SaveOutlined
} from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import Result from '@/components/result'
import { useSeatunnel } from './use-seatunnel'
import styles from './index.module.scss'
import type {
  SeatunnelEngineNode,
  SeatunnelJob,
  SeatunnelNode,
  SeatunnelRestoreItem,
  SeatunnelRestoreStatus
} from '@/service/modules/monitor/types'

const REFRESH_MILLIS = 30000

// A row of the restore dialog: a workflow instance, or a job without one
interface RestoreRow {
  key: string
  workflowInstanceId: number | null
  workflowInstanceName: string
  projectName: string
  tasks: string
  savepointTime: string
  statuses: SeatunnelRestoreStatus[]
  restorable: boolean
  // where its jobs ran: the DolphinScheduler workers without the port, the nodes of the cluster
  workers: string[]
  nodes: string[]
}

const restoreRows = (items: SeatunnelRestoreItem[]): RestoreRow[] => {
  const rows = new Map<string, RestoreRow>()
  for (const item of items) {
    const key = item.workflowInstanceId
      ? `workflow-${item.workflowInstanceId}`
      : `job-${item.jobId}`
    const row = rows.get(key) || {
      key,
      workflowInstanceId: item.workflowInstanceId,
      workflowInstanceName: item.workflowInstanceName || '-',
      projectName: item.projectName || '-',
      tasks: '',
      savepointTime: '',
      statuses: [],
      restorable: false,
      workers: [],
      nodes: []
    }
    const task = `${item.taskName || item.jobName || '-'} (job ${item.jobId})`
    row.tasks = row.tasks ? `${row.tasks}, ${task}` : task
    if (item.savepointTime && item.savepointTime > row.savepointTime) {
      row.savepointTime = item.savepointTime
    }
    if (!row.statuses.includes(item.status)) row.statuses.push(item.status)
    row.restorable = row.restorable || item.status === 'RESTORABLE'
    const worker = item.workerHost ? item.workerHost.replace(/:\d+$/, '') : null
    if (worker && !row.workers.includes(worker)) row.workers.push(worker)
    for (const node of item.engineNodes || []) {
      if (!row.nodes.includes(node)) row.nodes.push(node)
    }
    rows.set(key, row)
  }
  return Array.from(rows.values())
}

// The DolphinScheduler worker of a job without its port, e.g. 10.28.54.235
const workerOf = (job: SeatunnelJob) =>
  job.workerHost ? job.workerHost.replace(/:\d+$/, '') : null

const engineNodeName = (node: SeatunnelEngineNode) =>
  node.port ? `${node.host}:${node.port}` : node.host

const uniqueSorted = (values: Array<string | null | undefined>) =>
  Array.from(new Set(values.filter((value): value is string => !!value))).sort()

// The active master first, then the masters, the workers, the offline nodes
const rank = (node: SeatunnelNode) =>
  !node.online ? 3 : node.active ? 0 : node.role === 'WORKER' ? 2 : 1

const seatunnel = defineComponent({
  name: 'monitor-seatunnel',
  setup() {
    const { t } = useI18n()
    const {
      variables,
      getCluster,
      savepointJob,
      savepointAll,
      loadSavepointPending,
      openRestore,
      closeRestore,
      restore
    } = useSeatunnel()
    const router = useRouter()
    let timer: ReturnType<typeof setInterval> | undefined

    // the running jobs of the chosen DolphinScheduler worker and node of the cluster
    const shownJobs = computed(() =>
      (variables.cluster?.runningJobs || []).filter(
        (job) =>
          (!variables.filterWorker ||
            workerOf(job) === variables.filterWorker) &&
          (!variables.filterNode ||
            (job.engineNodes || []).some(
              (node) => engineNodeName(node) === variables.filterNode
            ))
      )
    )
    const workerOptions = computed(() =>
      uniqueSorted((variables.cluster?.runningJobs || []).map(workerOf)).map(
        (worker) => ({ label: worker, value: worker })
      )
    )
    const nodeOptions = computed(() =>
      uniqueSorted(
        (variables.cluster?.runningJobs || []).flatMap((job) =>
          (job.engineNodes || []).map(engineNodeName)
        )
      ).map((node) => ({ label: node, value: node }))
    )

    const openWorkflowInstance = (job: SeatunnelJob) => {
      if (!job.projectCode || !job.workflowInstanceId) return
      const route = router.resolve({
        name: 'workflow-instance-detail',
        params: { projectCode: job.projectCode, id: job.workflowInstanceId },
        query: job.workflowDefinitionCode
          ? { code: job.workflowDefinitionCode }
          : {}
      })
      window.open(route.href, '_blank')
    }

    onMounted(() => {
      getCluster()
      timer = setInterval(getCluster, REFRESH_MILLIS)
    })

    onUnmounted(() => {
      timer && clearInterval(timer)
    })

    return {
      t,
      ...toRefs(variables),
      shownJobs,
      workerOptions,
      nodeOptions,
      openWorkflowInstance,
      getCluster,
      savepointJob,
      savepointAll,
      loadSavepointPending,
      openRestore,
      closeRestore,
      restore
    }
  },
  render() {
    const {
      t,
      cluster,
      loading,
      getCluster,
      savepointJob,
      savepointAll,
      savepointAllLoading,
      savepointResults,
      savepointAllConfirmShow,
      savepointAllConfirmText,
      openRestore,
      closeRestore,
      restore,
      restoreShow,
      restoreLoading,
      restoreCandidates,
      restoreSelected,
      restoreConfirmText,
      restoreResults
    } = this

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
        title: t('monitor.seatunnel.ds_worker'),
        key: 'workerHost',
        width: 190,
        render: (job: SeatunnelJob) => {
          if (!job.workerHost) {
            return (
              <NTooltip>
                {{
                  trigger: () => <span class={styles.muted}>-</span>,
                  default: () => t('monitor.seatunnel.not_ds_job')
                }}
              </NTooltip>
            )
          }
          return (
            <NTooltip>
              {{
                trigger: () => (
                  <div
                    class={styles.link}
                    onClick={() => this.openWorkflowInstance(job)}
                  >
                    <NSpace size={4} align='center' wrap={false}>
                      <span>{workerOf(job)}</span>
                      {job.staleInstances ? (
                        <NIcon color='#f0a020'>
                          {h(ExclamationCircleOutlined)}
                        </NIcon>
                      ) : null}
                    </NSpace>
                    <div class={styles.muted}>{job.taskName}</div>
                  </div>
                ),
                default: () => (
                  <div>
                    <div>
                      {t('monitor.seatunnel.ds_worker_tip', {
                        host: job.workerHost,
                        project: job.projectName || '-',
                        workflow: job.workflowInstanceName || '-',
                        task: job.taskName || '-'
                      })}
                    </div>
                    {job.staleInstances ? (
                      <div>
                        {t('monitor.seatunnel.stale_instances', {
                          n: job.staleInstances
                        })}
                      </div>
                    ) : null}
                  </div>
                )
              }}
            </NTooltip>
          )
        }
      },
      {
        title: t('monitor.seatunnel.engine_nodes'),
        key: 'engineNodes',
        width: 220,
        render: (job: SeatunnelJob) => {
          const nodes = job.engineNodes || []
          const incomplete =
            job.engineNodesComplete === false ? (
              <NTooltip>
                {{
                  trigger: () => (
                    <NIcon color='#f0a020'>
                      {h(ExclamationCircleOutlined)}
                    </NIcon>
                  ),
                  default: () => t('monitor.seatunnel.nodes_incomplete')
                }}
              </NTooltip>
            ) : null
          if (!nodes.length) {
            return (
              <NSpace size={4} align='center' wrap={false}>
                <NTooltip>
                  {{
                    trigger: () => <span class={styles.muted}>-</span>,
                    default: () => t('monitor.seatunnel.unknown_nodes')
                  }}
                </NTooltip>
                {incomplete}
              </NSpace>
            )
          }
          return (
            <NSpace size={4} align='center'>
              {nodes.map((node) => (
                <NTooltip>
                  {{
                    trigger: () => (
                      <NTag
                        size='small'
                        bordered={false}
                        type={
                          node.role === 'MASTER'
                            ? 'info'
                            : node.role === 'WORKER'
                            ? 'success'
                            : 'default'
                        }
                      >
                        {`${engineNodeName(node)} · ${node.taskGroups}`}
                      </NTag>
                    ),
                    default: () =>
                      t('monitor.seatunnel.engine_node_tip', {
                        node: engineNodeName(node),
                        role: node.role,
                        n: node.taskGroups
                      })
                  }}
                </NTooltip>
              ))}
              {incomplete}
            </NSpace>
          )
        }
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
      },
      {
        title: t('monitor.seatunnel.operation'),
        key: 'operation',
        width: 80,
        render: (job: SeatunnelJob) => (
          <NPopconfirm onPositiveClick={() => savepointJob(job)}>
            {{
              trigger: () => (
                <NTooltip>
                  {{
                    trigger: () => (
                      <NButton circle size='small' type='warning'>
                        {{ icon: () => <NIcon>{h(SaveOutlined)}</NIcon> }}
                      </NButton>
                    ),
                    default: () => t('monitor.seatunnel.savepoint_stop')
                  }}
                </NTooltip>
              ),
              default: () =>
                t('monitor.seatunnel.savepoint_stop_confirm', {
                  name: job.jobName || job.jobId
                })
            }}
          </NPopconfirm>
        )
      }
    ]

    const failedResults = (savepointResults || []).filter(
      (result) => !result.success
    )
    const succeededCount =
      (savepointResults || []).length - failedResults.length
    const closeResults = () => {
      this.savepointResults = null
    }
    // "stop with savepoint": the jobs shown by the filters of the list, else every running job of the cluster;
    // the phrase must be typed first
    const filtered = !!(this.filterWorker || this.filterNode)
    const stoppedJobs: SeatunnelJob[] = filtered
      ? this.shownJobs
      : cluster.runningJobs
    const scope = [
      this.filterWorker
        ? `${t('monitor.seatunnel.ds_worker')} ${this.filterWorker}`
        : '',
      this.filterNode
        ? `${t('monitor.seatunnel.engine_nodes')} ${this.filterNode}`
        : ''
    ]
      .filter(Boolean)
      .join(' + ')
    const pending = this.savepointPending
    // the restore knows the last batch only: its jobs are restored before some other jobs are stopped
    const blockedByPending = filtered && !!pending && pending.length > 0
    const confirmPhrase = t(
      filtered
        ? 'monitor.seatunnel.savepoint_stop_filtered_phrase'
        : 'monitor.seatunnel.savepoint_stop_all_phrase'
    )
    const phraseTyped =
      (savepointAllConfirmText || '').trim() === confirmPhrase &&
      pending !== null &&
      !blockedByPending &&
      stoppedJobs.length > 0
    const openSavepointAllConfirm = () => {
      this.savepointAllConfirmText = ''
      this.savepointAllConfirmShow = true
      this.loadSavepointPending()
    }
    const pendingNames = (pending || [])
      .map((item) => item.taskName || item.jobName || item.jobId)
      .slice(0, 5)
      .join(', ')
    const closeSavepointAllConfirm = () => {
      this.savepointAllConfirmShow = false
      this.savepointAllConfirmText = ''
    }
    const confirmSavepointAll = () => {
      if (!phraseTyped) return false
      closeSavepointAllConfirm()
      savepointAll(filtered ? stoppedJobs.map((job) => job.jobId) : undefined)
      return true
    }
    const savepointAllConfirmModal = (
      <NModal
        show={savepointAllConfirmShow}
        preset='dialog'
        type='warning'
        style={filtered ? { width: '720px' } : undefined}
        title={
          filtered
            ? t('monitor.seatunnel.savepoint_stop_filtered', {
                n: stoppedJobs.length
              })
            : t('monitor.seatunnel.savepoint_stop_all')
        }
        positiveText={t('monitor.seatunnel.confirm')}
        negativeText={t('monitor.seatunnel.cancel')}
        positiveButtonProps={{ disabled: !phraseTyped }}
        onPositiveClick={confirmSavepointAll}
        onNegativeClick={closeSavepointAllConfirm}
        onUpdateShow={(show: boolean) => {
          if (!show) closeSavepointAllConfirm()
        }}
      >
        {{
          default: () => (
            <NSpace vertical>
              {pending === null ? (
                <NSpin size='small' />
              ) : pending.length > 0 ? (
                <NAlert type={blockedByPending ? 'error' : 'warning'}>
                  <NSpace vertical size={4}>
                    <span>
                      {t(
                        blockedByPending
                          ? 'monitor.seatunnel.savepoint_restore_first'
                          : 'monitor.seatunnel.savepoint_all_overrides',
                        {
                          n: pending.length,
                          names:
                            pendingNames + (pending.length > 5 ? ', ...' : '')
                        }
                      )}
                    </span>
                    {blockedByPending ? (
                      <NButton
                        size='small'
                        type='primary'
                        onClick={() => {
                          closeSavepointAllConfirm()
                          this.openRestore()
                        }}
                      >
                        {t('monitor.seatunnel.restore')}
                      </NButton>
                    ) : null}
                  </NSpace>
                </NAlert>
              ) : null}
              {filtered ? (
                <NSpace vertical size={4}>
                  <div>
                    {t('monitor.seatunnel.savepoint_stop_filtered_confirm', {
                      scope,
                      n: stoppedJobs.length
                    })}
                  </div>
                  <NDataTable
                    size='small'
                    maxHeight={240}
                    data={stoppedJobs}
                    rowKey={(job: SeatunnelJob) => job.jobId}
                    columns={[
                      {
                        title: t('monitor.seatunnel.job_name'),
                        key: 'jobName',
                        ellipsis: { tooltip: true }
                      },
                      {
                        title: t('monitor.seatunnel.ds_worker'),
                        key: 'workerHost',
                        width: 150,
                        render: (job: SeatunnelJob) => workerOf(job) || '-'
                      },
                      {
                        title: t('monitor.seatunnel.engine_nodes'),
                        key: 'engineNodes',
                        width: 200,
                        render: (job: SeatunnelJob) =>
                          (job.engineNodes || [])
                            .map(engineNodeName)
                            .join(', ') || '-'
                      }
                    ]}
                  />
                </NSpace>
              ) : (
                <div style={{ maxWidth: '420px' }}>
                  {t('monitor.seatunnel.savepoint_stop_all_confirm')}
                </div>
              )}
              <div>
                {t('monitor.seatunnel.savepoint_stop_all_input_tip', {
                  phrase: confirmPhrase
                })}
              </div>
              <NInput
                value={savepointAllConfirmText}
                onUpdateValue={(value: string) =>
                  (this.savepointAllConfirmText = value)
                }
                placeholder={confirmPhrase}
                class='input-savepoint-stop-all-confirm'
                onKeyup={(event: KeyboardEvent) => {
                  if (event.key === 'Enter') confirmSavepointAll()
                }}
              />
            </NSpace>
          )
        }}
      </NModal>
    )

    // "restore": the workflow instances of the last "stop all with savepoint" are recovered from the savepoints
    const restorePhrase = t('monitor.seatunnel.restore_phrase')
    const allRows = restoreRows(restoreCandidates?.items || [])
    const restoreWorker = this.restoreFilterWorker
    const restoreNode = this.restoreFilterNode
    const rows = allRows.filter(
      (row) =>
        (!restoreWorker || row.workers.includes(restoreWorker)) &&
        (!restoreNode || row.nodes.includes(restoreNode))
    )
    const restoreWorkerOptions = uniqueSorted(
      allRows.flatMap((row) => row.workers)
    ).map((worker) => ({ label: worker, value: worker }))
    const restoreNodeOptions = uniqueSorted(
      allRows.flatMap((row) => row.nodes)
    ).map((node) => ({ label: node, value: node }))
    // a filter selects the restorable workflow instances it shows
    const filterRestore = (worker: string | null, node: string | null) => {
      this.restoreFilterWorker = worker
      this.restoreFilterNode = node
      this.restoreSelected = allRows
        .filter(
          (row) =>
            row.restorable &&
            row.workflowInstanceId !== null &&
            (!worker || row.workers.includes(worker)) &&
            (!node || row.nodes.includes(node))
        )
        .map((row) => row.workflowInstanceId as number)
    }
    const restoreReady =
      (restoreConfirmText || '').trim() === restorePhrase &&
      restoreSelected.length > 0
    const confirmRestore = () => {
      if (!restoreReady) return false
      restore()
      return true
    }
    const restoreColumns = [
      {
        type: 'selection' as const,
        disabled: (row: RestoreRow) => !row.restorable
      },
      {
        title: t('monitor.seatunnel.restore_workflow_instance'),
        key: 'workflowInstanceName',
        width: 220,
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.seatunnel.restore_project'),
        key: 'projectName',
        width: 120,
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.seatunnel.restore_tasks'),
        key: 'tasks',
        ellipsis: { tooltip: true }
      },
      {
        title: t('monitor.seatunnel.ds_worker'),
        key: 'workers',
        width: 130,
        ellipsis: { tooltip: true },
        render: (row: RestoreRow) => row.workers.join(', ') || '-'
      },
      {
        title: t('monitor.seatunnel.engine_nodes'),
        key: 'nodes',
        width: 150,
        ellipsis: { tooltip: true },
        render: (row: RestoreRow) => row.nodes.join(', ') || '-'
      },
      {
        title: t('monitor.seatunnel.restore_savepoint_time'),
        key: 'savepointTime',
        width: 170,
        render: (row: RestoreRow) => row.savepointTime || '-'
      },
      {
        title: t('monitor.seatunnel.restore_status'),
        key: 'statuses',
        width: 200,
        render: (row: RestoreRow) =>
          h(
            NSpace,
            { size: 4 },
            {
              default: () =>
                row.statuses.map((status) =>
                  h(
                    NTag,
                    {
                      size: 'small',
                      type: status === 'RESTORABLE' ? 'success' : 'default'
                    },
                    {
                      default: () =>
                        t(`monitor.seatunnel.restore_status_${status}`)
                    }
                  )
                )
            }
          )
      }
    ]
    const restoreModal = (
      <NModal
        show={restoreShow}
        preset='dialog'
        type='warning'
        style={{ width: '1180px' }}
        title={t('monitor.seatunnel.restore')}
        positiveText={t('monitor.seatunnel.confirm')}
        negativeText={t('monitor.seatunnel.cancel')}
        positiveButtonProps={{ disabled: !restoreReady }}
        onPositiveClick={confirmRestore}
        onNegativeClick={closeRestore}
        onUpdateShow={(show: boolean) => {
          if (!show) closeRestore()
        }}
      >
        {{
          default: () =>
            restoreLoading && !restoreCandidates ? (
              <NSpin size='small' />
            ) : !restoreCandidates?.batchId ? (
              <span>{t('monitor.seatunnel.restore_no_batch')}</span>
            ) : (
              <NSpace vertical>
                <span>
                  {t('monitor.seatunnel.restore_batch', {
                    time: restoreCandidates.batchTime || '-',
                    operator: restoreCandidates.operatorName || '-'
                  })}
                </span>
                <span style={{ fontSize: '12px', opacity: 0.65 }}>
                  {t('monitor.seatunnel.restore_tips')}
                </span>
                {restoreWorkerOptions.length || restoreNodeOptions.length ? (
                  <NSpace size={8} align='center'>
                    <NSelect
                      size='small'
                      clearable
                      filterable
                      style={{ width: '200px' }}
                      placeholder={t('monitor.seatunnel.filter_worker')}
                      options={restoreWorkerOptions}
                      value={restoreWorker}
                      onUpdateValue={(value: string | null) =>
                        filterRestore(value, restoreNode)
                      }
                    />
                    <NSelect
                      size='small'
                      clearable
                      filterable
                      style={{ width: '220px' }}
                      placeholder={t('monitor.seatunnel.filter_node')}
                      options={restoreNodeOptions}
                      value={restoreNode}
                      onUpdateValue={(value: string | null) =>
                        filterRestore(restoreWorker, value)
                      }
                    />
                    {restoreWorker || restoreNode ? (
                      <span class={styles.muted}>
                        {t('monitor.seatunnel.restore_filtered_tip')}
                      </span>
                    ) : null}
                  </NSpace>
                ) : null}
                <NDataTable
                  size='small'
                  maxHeight={360}
                  columns={restoreColumns}
                  data={rows}
                  rowKey={(row: RestoreRow) =>
                    row.workflowInstanceId ?? row.key
                  }
                  checkedRowKeys={restoreSelected}
                  onUpdateCheckedRowKeys={(keys: Array<string | number>) =>
                    (this.restoreSelected = keys.filter(
                      (key): key is number => typeof key === 'number'
                    ))
                  }
                />
                <div>
                  {t('monitor.seatunnel.restore_input_tip', {
                    phrase: restorePhrase,
                    count: restoreSelected.length
                  })}
                </div>
                <NInput
                  value={restoreConfirmText}
                  onUpdateValue={(value: string) =>
                    (this.restoreConfirmText = value)
                  }
                  placeholder={restorePhrase}
                  class='input-restore-confirm'
                  onKeyup={(event: KeyboardEvent) => {
                    if (event.key === 'Enter') confirmRestore()
                  }}
                />
              </NSpace>
            )
        }}
      </NModal>
    )
    const failedRestores = (restoreResults || []).filter(
      (result) => !result.success
    )
    const restoreResultModal = (
      <NModal
        show={restoreResults !== null}
        preset='dialog'
        type={failedRestores.length ? 'warning' : 'success'}
        title={t('monitor.seatunnel.restore_result')}
        positiveText={t('monitor.seatunnel.close')}
        onPositiveClick={() => (this.restoreResults = null)}
        onUpdateShow={(show: boolean) => {
          if (!show) this.restoreResults = null
        }}
      >
        {{
          default: () =>
            !failedRestores.length ? (
              <span>
                {t('monitor.seatunnel.restore_success', {
                  count: (restoreResults || []).length
                })}
              </span>
            ) : (
              <NSpace vertical size={4}>
                <span>
                  {t('monitor.seatunnel.restore_partial', {
                    success:
                      (restoreResults || []).length - failedRestores.length,
                    failed: failedRestores.length
                  })}
                </span>
                {failedRestores.map((result) => (
                  <span>
                    {`${result.workflowInstanceName || '-'} (${
                      result.workflowInstanceId
                    }): ${result.message ?? '-'}`}
                  </span>
                ))}
              </NSpace>
            )
        }}
      </NModal>
    )

    const savepointResultModal = (
      <NModal
        show={savepointResults !== null}
        preset='dialog'
        type={failedResults.length ? 'warning' : 'success'}
        title={t('monitor.seatunnel.savepoint_stop_all_result')}
        positiveText={t('monitor.seatunnel.close')}
        onPositiveClick={closeResults}
        onUpdateShow={(show: boolean) => {
          if (!show) closeResults()
        }}
      >
        {{
          default: () =>
            !savepointResults || !savepointResults.length ? (
              <span>{t('monitor.seatunnel.savepoint_stop_all_none')}</span>
            ) : !failedResults.length ? (
              <span>
                {t('monitor.seatunnel.savepoint_stop_all_success', {
                  count: succeededCount
                })}
              </span>
            ) : (
              <NSpace vertical size={4}>
                <span>
                  {t('monitor.seatunnel.savepoint_stop_all_partial', {
                    success: succeededCount,
                    failed: failedResults.length
                  })}
                </span>
                {failedResults.map((result) => (
                  <span>
                    {`${result.jobName || '-'} (${result.jobId}): ${
                      result.message ?? '-'
                    }`}
                  </span>
                ))}
              </NSpace>
            )
        }}
      </NModal>
    )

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
          {{
            'header-extra': () => (
              <NSpace size={8}>
                <NButton
                  size='small'
                  type='warning'
                  loading={savepointAllLoading}
                  disabled={!stoppedJobs.length}
                  class='btn-savepoint-stop-all'
                  onClick={openSavepointAllConfirm}
                >
                  {{
                    icon: () => <NIcon>{h(SaveOutlined)}</NIcon>,
                    default: () =>
                      filtered
                        ? t('monitor.seatunnel.savepoint_stop_filtered', {
                            n: stoppedJobs.length
                          })
                        : t('monitor.seatunnel.savepoint_stop_all')
                  }}
                </NButton>
                <NButton
                  size='small'
                  type='primary'
                  loading={restoreLoading}
                  class='btn-seatunnel-restore'
                  onClick={() => openRestore()}
                >
                  {{
                    icon: () => <NIcon>{h(SyncOutlined)}</NIcon>,
                    default: () => t('monitor.seatunnel.restore')
                  }}
                </NButton>
              </NSpace>
            ),
            default: () => (
              <NSpace vertical size={8}>
                <NSpace size={8} align='center'>
                  <NSelect
                    size='small'
                    clearable
                    filterable
                    style={{ width: '220px' }}
                    placeholder={t('monitor.seatunnel.filter_worker')}
                    options={this.workerOptions}
                    value={this.filterWorker}
                    onUpdateValue={(value: string | null) =>
                      (this.filterWorker = value)
                    }
                  />
                  <NSelect
                    size='small'
                    clearable
                    filterable
                    style={{ width: '240px' }}
                    placeholder={t('monitor.seatunnel.filter_node')}
                    options={this.nodeOptions}
                    value={this.filterNode}
                    onUpdateValue={(value: string | null) =>
                      (this.filterNode = value)
                    }
                  />
                  {this.filterWorker || this.filterNode ? (
                    <span class={styles.muted}>
                      {t('monitor.seatunnel.filtered', {
                        n: this.shownJobs.length,
                        total: cluster.runningJobs.length
                      })}
                    </span>
                  ) : null}
                </NSpace>
                <NDataTable
                  columns={columns}
                  data={this.shownJobs}
                  size='small'
                  scrollX={1500}
                  rowKey={(job: SeatunnelJob) => job.jobId}
                  v-slots={{
                    empty: () => t('monitor.seatunnel.no_running_jobs')
                  }}
                />
              </NSpace>
            )
          }}
        </NCard>
        {savepointAllConfirmModal}
        {savepointResultModal}
        {restoreModal}
        {restoreResultModal}
      </NSpace>
    )
  }
})

export default seatunnel
