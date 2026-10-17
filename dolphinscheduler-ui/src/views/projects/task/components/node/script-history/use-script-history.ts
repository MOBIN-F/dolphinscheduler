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

import { computed, ref } from 'vue'
import { queryTaskDefinitionVersions } from '@/service/modules/task-definition'
import type { TaskDefinitionVersion } from '@/service/modules/task-definition/types'

const PAGE_SIZE = 20

export type CompareTarget = 'current' | 'previous'

/**
 * The script of a saved version, empty when the version does not use a custom config.
 */
export function scriptOf(version?: TaskDefinitionVersion): string {
  if (!version?.taskParams) return ''
  try {
    const params =
      typeof version.taskParams === 'string'
        ? JSON.parse(version.taskParams)
        : version.taskParams
    return params.useCustom === false ? '' : params.rawScript || ''
  } catch (e) {
    return ''
  }
}

/**
 * The saved versions of a task: the script of a version is compared with the editor or the version before.
 */
export function useScriptHistory(projectCode: number, taskCode?: number) {
  const visible = ref(false)
  const versions = ref<TaskDefinitionVersion[]>([])
  const total = ref(0)
  const loading = ref(false)
  // The request failed, the message is shown by the request interceptor
  const failed = ref(false)
  const selected = ref<number | null>(null)
  const compareWith = ref<CompareTarget>('current')
  let pageNo = 0

  const hasMore = computed(() => versions.value.length < total.value)

  const loadMore = async () => {
    if (!taskCode || loading.value) return
    loading.value = true
    failed.value = false
    try {
      const page = await queryTaskDefinitionVersions(projectCode, taskCode, {
        pageNo: pageNo + 1,
        pageSize: PAGE_SIZE
      })
      pageNo++
      const known = new Set(versions.value.map((item) => item.version))
      versions.value = versions.value.concat(
        (page?.totalList || []).filter((item) => !known.has(item.version))
      )
      total.value = page?.total || 0
      if (selected.value === null && versions.value.length) {
        selected.value = versions.value[0].version
      }
    } catch (e) {
      failed.value = true
    } finally {
      loading.value = false
    }
  }

  const open = () => {
    visible.value = true
    // Reloaded on each opening, a version may have been saved in the meantime
    versions.value = []
    total.value = 0
    pageNo = 0
    selected.value = null
    loadMore()
  }

  const close = () => {
    visible.value = false
  }

  const selectedIndex = computed(() =>
    versions.value.findIndex((item) => item.version === selected.value)
  )
  const selectedVersion = computed(() =>
    selectedIndex.value >= 0 ? versions.value[selectedIndex.value] : undefined
  )
  // The versions are sorted by version desc, the version before is the next one
  const previousVersion = computed(() =>
    selectedIndex.value >= 0
      ? versions.value[selectedIndex.value + 1]
      : undefined
  )

  const select = (version: number) => {
    selected.value = version
    // The version before the last loaded one is on the next page
    if (selectedIndex.value === versions.value.length - 1 && hasMore.value) {
      loadMore()
    }
  }

  return {
    visible,
    versions,
    total,
    loading,
    failed,
    selected,
    compareWith,
    hasMore,
    selectedVersion,
    previousVersion,
    hasTask: !!taskCode,
    open,
    close,
    select,
    loadMore
  }
}

export type ScriptHistory = ReturnType<typeof useScriptHistory>
