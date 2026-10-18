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
  reactive,
  ref,
  watch
} from 'vue'
import {
  NAlert,
  NButton,
  NDataTable,
  NGrid,
  NGridItem,
  NInput,
  NPagination,
  NPopconfirm,
  NSelect,
  NSpace,
  NStatistic,
  NSwitch,
  NTag
} from 'naive-ui'
import { useI18n } from 'vue-i18n'
import Card from '@/components/card'
import {
  exportSync,
  querySyncFilters,
  querySyncRelations,
  querySyncSummary,
  refreshSync
} from '@/service/modules/seatunnel-sync'
import type {
  InstanceStat,
  SyncFilters,
  SyncQuery,
  SyncRefreshResult,
  SyncRelation,
  SyncSummary
} from '@/service/modules/seatunnel-sync/types'
import { useColumns } from './use-columns'
import styles from './index.module.scss'

const emptyQuery = (): SyncQuery => ({
  direction: '',
  categories: [],
  address: undefined,
  connKey: undefined,
  keyword: '',
  projectCode: undefined,
  releaseState: undefined,
  mode: undefined,
  stale: undefined
})

const SeatunnelSync = defineComponent({
  name: 'SeatunnelSync',
  setup() {
    const { t, locale } = useI18n()
    const k = (key: string, values?: Record<string, unknown>) =>
      values
        ? t(`datasource.seatunnel_sync.${key}`, values)
        : t(`datasource.seatunnel_sync.${key}`)
    const { getColumns } = useColumns()
    const columns = ref(getColumns())
    watch(locale, () => (columns.value = getColumns()))

    const query = reactive<SyncQuery>(emptyQuery())
    const fold = ref(false)
    const filters = ref<SyncFilters>({
      categories: [],
      instances: [],
      connKeys: [],
      projects: []
    })
    const summary = ref<SyncSummary>()
    const rows = ref<SyncRelation[]>([])
    const total = ref(0)
    const page = ref(1)
    const pageSize = ref(30)
    const loading = ref(false)
    const refreshing = ref(false)
    const checked = ref<number[]>([])
    const refreshResult = ref<SyncRefreshResult>()

    const current = (): SyncQuery => ({ ...query, fold: fold.value })

    const loadRows = async () => {
      loading.value = true
      try {
        const result = await querySyncRelations(
          current(),
          page.value,
          pageSize.value
        )
        rows.value = result?.totalList || []
        total.value = result?.total || 0
      } finally {
        loading.value = false
      }
    }

    const loadSummary = async () => {
      summary.value = await querySyncSummary(current())
    }

    const loadFilters = async () => {
      filters.value = await querySyncFilters()
    }

    const search = () => {
      page.value = 1
      checked.value = []
      loadRows()
      loadSummary()
    }

    const reset = () => {
      Object.assign(query, emptyQuery())
      search()
    }

    const onRefresh = async (taskCodes?: number[]) => {
      refreshing.value = true
      try {
        refreshResult.value = await refreshSync(taskCodes)
        window.$message.success(
          k('refresh_done', {
            tasks: refreshResult.value.taskCount,
            ok: refreshResult.value.okCount,
            partial: refreshResult.value.partialCount,
            failed: refreshResult.value.failedCount,
            relations: refreshResult.value.relationCount,
            seconds: (refreshResult.value.millis / 1000).toFixed(1)
          })
        )
        checked.value = []
        await loadFilters()
        search()
      } finally {
        refreshing.value = false
      }
    }

    // The selected rows are refreshed by their tasks
    const checkedTasks = computed(() => {
      const codes = new Set<number>()
      rows.value.forEach((row) => {
        if (checked.value.includes(row.id)) codes.add(row.taskCode)
      })
      return Array.from(codes)
    })

    const selectInstance = (instance: InstanceStat) => {
      query.categories = [instance.category]
      query.address = instance.address
      search()
    }

    watch(fold, search)

    onMounted(() => {
      loadFilters()
      search()
    })

    const instanceOptions = computed(() =>
      filters.value.instances
        .filter(
          (instance) =>
            !query.categories?.length ||
            query.categories.includes(instance.category)
        )
        .map((instance) => ({
          label: `${instance.category}  ${instance.address}${
            instance.connKey ? ` (${instance.connKey})` : ''
          }`,
          value: instance.address
        }))
    )

    const renderStatistics = () => {
      const value = summary.value
      return (
        <NGrid cols='2 s:3 m:4 l:7' xGap={12} yGap={12} responsive='screen'>
          <NGridItem>
            <NStatistic label={k('task_count')} value={value?.taskCount ?? 0}>
              {{
                suffix: () => (
                  <span class={styles.muted}>
                    {k('online', { count: value?.onlineTaskCount ?? 0 })}
                  </span>
                )
              }}
            </NStatistic>
          </NGridItem>
          <NGridItem>
            <NStatistic
              label={k('source_object_count')}
              value={value?.sourceObjectCount ?? 0}
            />
          </NGridItem>
          <NGridItem>
            <NStatistic
              label={k('sink_object_count')}
              value={value?.sinkObjectCount ?? 0}
            />
          </NGridItem>
          <NGridItem>
            <NStatistic
              label={k('instance_count')}
              value={value?.instanceCount ?? 0}
            />
          </NGridItem>
          <NGridItem>
            <NStatistic
              label={k('outdated_count')}
              value={value?.outdatedTaskCount ?? 0}
            />
          </NGridItem>
          <NGridItem>
            <NStatistic
              label={k('problem_count')}
              value={value?.problemTaskCount ?? 0}
            />
          </NGridItem>
          <NGridItem>
            <NStatistic label={k('last_refresh')}>
              <span class={styles.time}>
                {value?.lastRefreshTime || k('never_refreshed')}
              </span>
            </NStatistic>
          </NGridItem>
        </NGrid>
      )
    }

    const instanceColumns = () => [
      {
        title: k('category'),
        key: 'category',
        width: 130,
        render: (row: InstanceStat) =>
          h(NTag, { size: 'small', bordered: false }, () => row.category)
      },
      { title: k('instance'), key: 'address', minWidth: 220 },
      { title: k('conn_key'), key: 'connKey', width: 140 },
      { title: k('tasks'), key: 'taskCount', width: 90 },
      { title: k('read_objects'), key: 'sourceObjectCount', width: 110 },
      { title: k('written_objects'), key: 'sinkObjectCount', width: 110 }
    ]

    const renderInstances = () => (
      <NDataTable
        size='small'
        columns={instanceColumns()}
        data={summary.value?.instances || []}
        maxHeight={260}
        rowProps={(row: InstanceStat) => ({
          class: styles.clickable,
          onClick: () => selectInstance(row)
        })}
      />
    )

    const renderTopObjects = () => (
      <div class={styles.top}>
        {(summary.value?.topObjects || []).map((item) => (
          <div class={styles['top-item']}>
            <NTag size='small' bordered={false}>
              {item.category}
            </NTag>
            <span class={styles['top-name']}>
              {[item.database, item.object].filter(Boolean).join(' . ')}
            </span>
            <span class={styles.muted}>
              {item.address} · {item.taskCount}
            </span>
          </div>
        ))}
      </div>
    )

    const renderFilters = () => (
      <NSpace vertical size='small'>
        <NSpace align='center' size='small'>
          <NSelect
            class={styles.narrow}
            size='small'
            v-model:value={query.direction}
            options={[
              { label: k('direction_any'), value: '' },
              { label: k('direction_source'), value: 'SOURCE' },
              { label: k('direction_sink'), value: 'SINK' }
            ]}
          />
          <NSelect
            class={styles.wide}
            size='small'
            multiple
            clearable
            maxTagCount={2}
            placeholder={k('category')}
            v-model:value={query.categories}
            options={filters.value.categories.map((category) => ({
              label: category,
              value: category
            }))}
          />
          <NSelect
            class={styles.instance}
            size='small'
            clearable
            filterable
            placeholder={k('instance')}
            v-model:value={query.address}
            options={instanceOptions.value}
          />
          <NSelect
            class={styles.narrow}
            size='small'
            clearable
            filterable
            placeholder={k('conn_key')}
            v-model:value={query.connKey}
            options={filters.value.connKeys.map((key) => ({
              label: key,
              value: key
            }))}
          />
          <NInput
            class={styles.wide}
            size='small'
            clearable
            placeholder={k('keyword')}
            v-model:value={query.keyword}
            onKeyup={(event: KeyboardEvent) => {
              if (event.key === 'Enter') search()
            }}
          />
          <NSelect
            class={styles.narrow}
            size='small'
            clearable
            filterable
            placeholder={k('project')}
            v-model:value={query.projectCode}
            options={filters.value.projects.map((project) => ({
              label: project.name,
              value: project.code
            }))}
          />
          <NSelect
            class={styles.narrow}
            size='small'
            clearable
            placeholder={k('release_state')}
            v-model:value={query.releaseState}
            options={[
              { label: k('release_online'), value: 1 },
              { label: k('release_offline'), value: 0 }
            ]}
          />
          <NSelect
            class={styles.narrow}
            size='small'
            clearable
            placeholder={k('mode')}
            v-model:value={query.mode}
            options={['LITERAL', 'REGEX', 'SQL', 'PARAM', 'UNKNOWN'].map(
              (mode) => ({ label: k(`mode_${mode}`), value: mode })
            )}
          />
          <NSelect
            class={styles.narrow}
            size='small'
            clearable
            placeholder={k('state')}
            v-model:value={query.stale}
            options={[
              { label: k('state_fresh'), value: 0 },
              { label: k('state_stale'), value: 1 },
              { label: k('state_unexpanded'), value: 2 }
            ]}
          />
          <NButton size='small' type='primary' onClick={search}>
            {k('search')}
          </NButton>
          <NButton size='small' onClick={reset}>
            {k('reset')}
          </NButton>
        </NSpace>
        <NSpace justify='space-between' align='center'>
          <NSpace align='center' size='small'>
            <NSwitch size='small' v-model:value={fold.value} />
            <span>{k('fold')}</span>
          </NSpace>
          <NSpace size='small'>
            <NPopconfirm onPositiveClick={() => onRefresh()}>
              {{
                trigger: () => (
                  <NButton
                    size='small'
                    type='primary'
                    loading={refreshing.value}
                  >
                    {k('refresh_all')}
                  </NButton>
                ),
                default: () => (
                  <div class={styles.confirm}>{k('refresh_all_confirm')}</div>
                )
              }}
            </NPopconfirm>
            <NButton
              size='small'
              disabled={!checkedTasks.value.length || refreshing.value}
              onClick={() => onRefresh(checkedTasks.value)}
            >
              {checkedTasks.value.length
                ? k('refresh_selected_count', {
                    count: checkedTasks.value.length
                  })
                : k('refresh_selected')}
            </NButton>
            <NButton size='small' onClick={() => exportSync(current())}>
              {k('export')}
            </NButton>
          </NSpace>
        </NSpace>
        {refreshing.value && <NAlert type='info'>{k('refreshing')}</NAlert>}
        {!refreshing.value && !!refreshResult.value?.problems.length && (
          <NAlert
            type='warning'
            title={k('refresh_problems')}
            closable
            onClose={() => (refreshResult.value = undefined)}
          >
            <ul class={styles.problems}>
              {refreshResult.value.problems.map((problem) => (
                <li>{problem}</li>
              ))}
            </ul>
          </NAlert>
        )}
      </NSpace>
    )

    return () => (
      <NSpace vertical>
        <Card title={k('title')}>
          <NSpace vertical>
            <div class={styles.muted}>{k('description')}</div>
            {renderStatistics()}
            <NGrid cols='1 l:3' xGap={16} responsive='screen'>
              <NGridItem span='1 l:2'>
                <div class={styles.subtitle}>{k('instances')}</div>
                {renderInstances()}
              </NGridItem>
              <NGridItem>
                <div class={styles.subtitle}>{k('top_objects')}</div>
                {renderTopObjects()}
              </NGridItem>
            </NGrid>
          </NSpace>
        </Card>
        <Card>
          <NSpace vertical>
            {renderFilters()}
            <NDataTable
              columns={columns.value}
              data={rows.value}
              loading={loading.value}
              rowKey={(row: SyncRelation) => row.id}
              checkedRowKeys={checked.value}
              onUpdateCheckedRowKeys={(keys: Array<string | number>) =>
                (checked.value = keys as number[])
              }
              scrollX={1500}
              striped
              size='small'
              v-slots={{ empty: () => <span>{k('empty')}</span> }}
            />
            <NSpace justify='center'>
              <NPagination
                page={page.value}
                pageSize={pageSize.value}
                itemCount={total.value}
                showQuickJumper
                showSizePicker
                pageSizes={[30, 50, 100]}
                onUpdatePage={(value: number) => {
                  page.value = value
                  loadRows()
                }}
                onUpdatePageSize={(value: number) => {
                  pageSize.value = value
                  page.value = 1
                  loadRows()
                }}
              />
            </NSpace>
          </NSpace>
        </Card>
      </NSpace>
    )
  }
})

export default SeatunnelSync
