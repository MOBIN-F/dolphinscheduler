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

import { reactive } from 'vue'
import { useI18n } from 'vue-i18n'
import {
  querySeatunnelCluster,
  querySeatunnelRestoreCandidates,
  restoreSeatunnelCluster,
  savepointSeatunnelCluster,
  savepointSeatunnelJob
} from '@/service/modules/monitor'
import type {
  SeatunnelCluster,
  SeatunnelJob,
  SeatunnelRestoreCandidates,
  SeatunnelRestoreItem,
  SeatunnelRestoreResult,
  SeatunnelSavepointResult
} from '@/service/modules/monitor/types'

export function useSeatunnel() {
  const { t } = useI18n()
  const variables = reactive({
    cluster: null as SeatunnelCluster | null,
    loading: false,
    savepointAllLoading: false,
    // "stop all with savepoint" runs only after its phrase is typed in the dialog
    savepointAllConfirmShow: false,
    savepointAllConfirmText: '',
    // the results of the last "stop all with savepoint", shown in a dialog
    savepointResults: null as SeatunnelSavepointResult[] | null,
    // "restore": the jobs of the last "stop all with savepoint", restored after the phrase is typed
    restoreShow: false,
    restoreLoading: false,
    restoreCandidates: null as SeatunnelRestoreCandidates | null,
    restoreSelected: [] as number[],
    restoreConfirmText: '',
    restoreResults: null as SeatunnelRestoreResult[] | null,
    // the running jobs of a DolphinScheduler worker, of a node of the cluster; null for all
    filterWorker: null as string | null,
    filterNode: null as string | null,
    // the jobs of the last batch which are not restored yet, read when the stop is confirmed
    savepointPending: null as SeatunnelRestoreItem[] | null,
    // the restore dialog: the workflow instances of a DolphinScheduler worker, of a node of the cluster
    restoreFilterWorker: null as string | null,
    restoreFilterNode: null as string | null
  })

  const getCluster = async () => {
    variables.loading = true
    try {
      variables.cluster = (await querySeatunnelCluster()) as SeatunnelCluster
    } finally {
      variables.loading = false
    }
  }

  // the savepoint is only triggered, the job stops asynchronously once it is done
  const savepointJob = async (job: SeatunnelJob) => {
    try {
      await savepointSeatunnelJob(job.jobId)
      window.$message.success(t('monitor.seatunnel.savepoint_triggered'))
    } finally {
      getCluster()
    }
  }

  // the jobs of the last batch which are not restored yet: they block a stop of some jobs
  const loadSavepointPending = async () => {
    variables.savepointPending = null
    try {
      const candidates =
        (await querySeatunnelRestoreCandidates()) as SeatunnelRestoreCandidates | null
      variables.savepointPending = (candidates?.items || []).filter(
        (item) =>
          item.status === 'RESTORABLE' || item.status === 'SAVEPOINT_PENDING'
      )
    } catch (err) {
      // e.g. the batches are not recorded: nothing to restore with one click
      variables.savepointPending = []
    }
  }

  // jobIds: the chosen jobs, all the running jobs without them
  const savepointAll = async (jobIds?: string[]) => {
    variables.savepointAllLoading = true
    try {
      const results = (await savepointSeatunnelCluster(jobIds)) as
        | SeatunnelSavepointResult[]
        | null
      variables.savepointResults = results || []
    } finally {
      variables.savepointAllLoading = false
      getCluster()
    }
  }

  const openRestore = async () => {
    variables.restoreConfirmText = ''
    variables.restoreSelected = []
    variables.restoreFilterWorker = null
    variables.restoreFilterNode = null
    variables.restoreCandidates = null
    variables.restoreLoading = true
    variables.restoreShow = true
    try {
      const candidates =
        (await querySeatunnelRestoreCandidates()) as SeatunnelRestoreCandidates | null
      variables.restoreCandidates = candidates
      // every restorable workflow instance is selected
      variables.restoreSelected = Array.from(
        new Set(
          (candidates?.items || [])
            .filter(
              (item) => item.status === 'RESTORABLE' && item.workflowInstanceId
            )
            .map((item) => item.workflowInstanceId as number)
        )
      )
    } catch (err) {
      variables.restoreShow = false
    } finally {
      variables.restoreLoading = false
    }
  }

  const closeRestore = () => {
    variables.restoreShow = false
    variables.restoreConfirmText = ''
  }

  const restore = async () => {
    const ids = [...variables.restoreSelected]
    closeRestore()
    variables.restoreLoading = true
    try {
      const results = (await restoreSeatunnelCluster(ids)) as
        | SeatunnelRestoreResult[]
        | null
      variables.restoreResults = results || []
    } finally {
      variables.restoreLoading = false
      getCluster()
    }
  }

  return {
    variables,
    getCluster,
    savepointJob,
    savepointAll,
    loadSavepointPending,
    openRestore,
    closeRestore,
    restore
  }
}
