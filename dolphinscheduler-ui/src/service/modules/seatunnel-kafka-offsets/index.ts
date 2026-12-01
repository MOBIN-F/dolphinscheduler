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
import type {
  KafkaStartPlan,
  KafkaStartRequest,
  KafkaStartStatus
} from './types'

export function queryKafkaStartStatus(
  projectCode: number,
  code: number
): Promise<KafkaStartStatus[]> {
  return axios({
    url: `/projects/${projectCode}/seatunnel-kafka-offsets`,
    method: 'get',
    params: { code }
  }) as unknown as Promise<KafkaStartStatus[]>
}

export function checkKafkaStart(
  projectCode: number,
  workflowCode: number,
  taskCodes?: Array<number | string>
): Promise<KafkaStartStatus[]> {
  return axios({
    url: `/projects/${projectCode}/seatunnel-kafka-offsets/start-check`,
    method: 'get',
    params: {
      workflowCode,
      taskCodes: taskCodes && taskCodes.length ? taskCodes.join(',') : undefined
    }
  }) as unknown as Promise<KafkaStartStatus[]>
}

export function previewKafkaStart(
  projectCode: number,
  data: KafkaStartRequest
): Promise<KafkaStartPlan> {
  return axios({
    url: `/projects/${projectCode}/seatunnel-kafka-offsets/preview`,
    method: 'post',
    data
  }) as unknown as Promise<KafkaStartPlan>
}

export function applyKafkaStart(
  projectCode: number,
  data: KafkaStartRequest
): Promise<KafkaStartPlan> {
  return axios({
    url: `/projects/${projectCode}/seatunnel-kafka-offsets/apply`,
    method: 'post',
    data
  }) as unknown as Promise<KafkaStartPlan>
}
