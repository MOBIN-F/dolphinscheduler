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

import { axios } from '@/service/service'
import utils from '@/utils'
import type {
  SyncFilters,
  SyncQuery,
  SyncRefreshResult,
  SyncRelationPage,
  SyncSummary
} from './types'

/**
 * A refresh connects to the Kafka clusters and the databases of the tasks, it may take minutes
 */
const REFRESH_TIMEOUT = 10 * 60 * 1000

/**
 * The query parameters: the lists are joined by commas, the empty values are dropped
 */
function params(query: SyncQuery): Record<string, string | number | boolean> {
  const result: Record<string, string | number | boolean> = {}
  Object.entries(query).forEach(([key, value]) => {
    if (value === undefined || value === null || value === '') return
    if (Array.isArray(value)) {
      if (value.length) result[key] = value.join(',')
    } else {
      result[key] = value
    }
  })
  return result
}

export function querySyncRelations(
  query: SyncQuery,
  pageNo: number,
  pageSize: number
): Promise<SyncRelationPage> {
  return axios({
    url: '/seatunnel-sync/relations',
    method: 'get',
    params: { ...params(query), pageNo, pageSize }
  }) as any
}

export function querySyncSummary(query: SyncQuery): Promise<SyncSummary> {
  return axios({
    url: '/seatunnel-sync/summary',
    method: 'get',
    params: params(query)
  }) as any
}

export function querySyncFilters(): Promise<SyncFilters> {
  return axios({ url: '/seatunnel-sync/filters', method: 'get' }) as any
}

export function refreshSync(taskCodes?: number[]): Promise<SyncRefreshResult> {
  return axios({
    url: '/seatunnel-sync/refresh',
    method: 'post',
    data:
      taskCodes && taskCodes.length ? { taskCodes: taskCodes.join(',') } : {},
    timeout: REFRESH_TIMEOUT
  }) as any
}

export function exportSync(query: SyncQuery) {
  utils.downloadFile('seatunnel-sync/export', params(query))
}

/**
 * The name of a SeaTunnel task from its config: <source>_<sink table>_<sink>, e.g. kafka_orders_postgresql
 */
export function generateTaskName(script: string): Promise<string> {
  return axios({
    url: '/seatunnel-sync/task-name',
    method: 'post',
    headers: { 'Content-Type': 'application/json' },
    data: JSON.stringify({ script })
  }) as any
}
