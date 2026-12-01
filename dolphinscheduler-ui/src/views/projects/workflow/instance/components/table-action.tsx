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

import { defineComponent, PropType, ref, toRefs } from 'vue'
import {
  NSpace,
  NTooltip,
  NButton,
  NIcon,
  NPopconfirm,
  NCheckbox
} from 'naive-ui'
import {
  DeleteOutlined,
  FormOutlined,
  SyncOutlined,
  CloseOutlined,
  CloseCircleOutlined,
  PauseCircleOutlined,
  ControlOutlined,
  PlayCircleOutlined
} from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import { useRoute, useRouter } from 'vue-router'
import type { Router } from 'vue-router'
import { IWorkflowInstance } from '@/service/modules/workflow-instances/types'
import { queryWorkflowInstanceById } from '@/service/modules/workflow-instances'

// whether the workflow instance has a SeaTunnel task, by its id
const seatunnelInstances = new Map<number, boolean>()

const props = {
  row: {
    type: Object as PropType<IWorkflowInstance>,
    required: true
  }
}

export default defineComponent({
  name: 'TableAction',
  props,
  emits: [
    'updateList',
    'reRun',
    'reStore',
    'stop',
    'suspend',
    'deleteInstance'
  ],
  setup(props, ctx) {
    const router: Router = useRouter()
    const route = useRoute()

    // "restore from savepoint" of the rerun, shown when the workflow has a SeaTunnel task
    const hasSeatunnelTask = ref(false)
    // not checked by default: the user chooses to restore the savepoints
    const seatunnelRestore = ref(false)

    const handleReRunShow = (show: boolean) => {
      if (!show) return
      seatunnelRestore.value = false
      const id = props.row!.id
      if (seatunnelInstances.has(id)) {
        hasSeatunnelTask.value = !!seatunnelInstances.get(id)
        return
      }
      hasSeatunnelTask.value = false
      queryWorkflowInstanceById(id, Number(route.params.projectCode)).then(
        (res: any) => {
          const tasks = res?.dagData?.taskDefinitionList || []
          const has = tasks.some((task: any) => task.taskType === 'SEATUNNEL')
          seatunnelInstances.set(id, has)
          hasSeatunnelTask.value = has
        }
      )
    }

    const handleEdit = () => {
      router.push({
        name: 'workflow-instance-detail',
        params: { id: props.row!.id },
        query: { code: props.row!.workflowDefinitionCode }
      })
    }

    const handleGantt = () => {
      router.push({
        name: 'workflow-instance-gantt',
        params: { id: props.row!.id },
        query: { code: props.row!.workflowDefinitionCode }
      })
    }

    const handleReRun = () => {
      ctx.emit('reRun', hasSeatunnelTask.value && seatunnelRestore.value)
    }

    const handleReStore = () => {
      ctx.emit('reStore')
    }

    const handleStop = () => {
      ctx.emit('stop')
    }

    const handleSuspend = () => {
      ctx.emit('suspend')
    }

    const handleDeleteInstance = () => {
      ctx.emit('deleteInstance')
    }

    return {
      handleEdit,
      handleReRun,
      handleReRunShow,
      hasSeatunnelTask,
      seatunnelRestore,
      handleReStore,
      handleStop,
      handleSuspend,
      handleDeleteInstance,
      handleGantt,
      ...toRefs(props)
    }
  },
  render() {
    const { t } = useI18n()
    const state = this.row?.state

    return (
      <NSpace>
        <NTooltip trigger={'hover'}>
          {{
            default: () => t('project.workflow.edit'),
            trigger: () => (
              <NButton
                tag='div'
                size='small'
                type='info'
                circle
                class='btn-edit'
                disabled={
                  (state !== 'SUCCESS' &&
                    state !== 'PAUSE' &&
                    state !== 'FAILURE' &&
                    state !== 'STOP') ||
                  this.row?.disabled
                }
                onClick={this.handleEdit}
              >
                <NIcon>
                  <FormOutlined />
                </NIcon>
              </NButton>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () => t('project.workflow.rerun'),
            trigger: () => (
              <NPopconfirm
                onPositiveClick={this.handleReRun}
                onUpdateShow={this.handleReRunShow}
              >
                {{
                  default: () => (
                    <NSpace vertical size={4}>
                      <span>{t('project.workflow.rerun_confirm')}</span>
                      {this.hasSeatunnelTask && (
                        <NCheckbox
                          v-model:checked={this.seatunnelRestore}
                          class='checkbox-rerun-seatunnel-restore'
                        >
                          {t('project.workflow.seatunnel_restore')}
                        </NCheckbox>
                      )}
                      {this.hasSeatunnelTask && (
                        <span style={{ fontSize: '12px', opacity: 0.65 }}>
                          {t('project.workflow.seatunnel_restore_tips')}
                        </span>
                      )}
                    </NSpace>
                  ),
                  trigger: () => (
                    <NButton
                      tag='div'
                      size='small'
                      type='info'
                      circle
                      class='btn-rerun'
                      disabled={
                        (state !== 'SUCCESS' &&
                          state !== 'PAUSE' &&
                          state !== 'FAILURE' &&
                          state !== 'STOP') ||
                        this.row?.disabled
                      }
                    >
                      {this.row?.buttonType === 'run' ? (
                        <span>{this.row?.count}</span>
                      ) : (
                        <NIcon>
                          <SyncOutlined />
                        </NIcon>
                      )}
                    </NButton>
                  )
                }}
              </NPopconfirm>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () => t('project.workflow.recovery_failed'),
            trigger: () => (
              <NPopconfirm onPositiveClick={this.handleReStore}>
                {{
                  default: () => t('project.workflow.recovery_failed_confirm'),
                  trigger: () => (
                    <NButton
                      tag='div'
                      size='small'
                      type='primary'
                      circle
                      disabled={state !== 'FAILURE' || this.row?.disabled}
                    >
                      {this.row?.buttonType === 'store' ? (
                        <span>{this.row?.count}</span>
                      ) : (
                        <NIcon>
                          <CloseCircleOutlined />
                        </NIcon>
                      )}
                    </NButton>
                  )
                }}
              </NPopconfirm>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () =>
              state === 'STOP'
                ? t('project.workflow.recovery_suspend')
                : t('project.workflow.stop'),
            trigger: () => (
              <NPopconfirm onPositiveClick={this.handleStop}>
                {{
                  default: () =>
                    state === 'STOP'
                      ? t('project.workflow.recovery_suspend_confirm')
                      : t('project.workflow.stop_confirm'),
                  trigger: () => (
                    <NButton
                      tag='div'
                      size='small'
                      type='error'
                      circle
                      disabled={
                        (state !== 'RUNNING_EXECUTION' && state !== 'STOP') ||
                        this.row?.disabled
                      }
                    >
                      <NIcon>
                        {state === 'STOP' ? (
                          <PlayCircleOutlined />
                        ) : (
                          <CloseOutlined />
                        )}
                      </NIcon>
                    </NButton>
                  )
                }}
              </NPopconfirm>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () =>
              state === 'PAUSE'
                ? t('project.workflow.recovery_suspend')
                : t('project.workflow.pause'),
            trigger: () => (
              <NButton
                tag='div'
                size='small'
                type='warning'
                circle
                disabled={
                  (state !== 'RUNNING_EXECUTION' && state !== 'PAUSE') ||
                  this.row?.disabled
                }
                onClick={this.handleSuspend}
              >
                <NIcon>
                  {state === 'PAUSE' ? (
                    <PlayCircleOutlined />
                  ) : (
                    <PauseCircleOutlined />
                  )}
                </NIcon>
              </NButton>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () => t('project.workflow.delete'),
            trigger: () => (
              <NPopconfirm onPositiveClick={this.handleDeleteInstance}>
                {{
                  default: () => t('project.workflow.delete_confirm'),
                  trigger: () => (
                    <NButton
                      tag='div'
                      size='small'
                      type='error'
                      circle
                      disabled={
                        (state !== 'SUCCESS' &&
                          state !== 'FAILURE' &&
                          state !== 'STOP' &&
                          state !== 'PAUSE') ||
                        this.row?.disabled
                      }
                    >
                      <NIcon>
                        <DeleteOutlined />
                      </NIcon>
                    </NButton>
                  )
                }}
              </NPopconfirm>
            )
          }}
        </NTooltip>
        <NTooltip trigger={'hover'}>
          {{
            default: () => t('project.workflow.gantt'),
            trigger: () => (
              <NButton
                tag='div'
                size='small'
                type='info'
                circle
                disabled={this.row?.disabled}
                onClick={this.handleGantt}
              >
                <NIcon>
                  <ControlOutlined />
                </NIcon>
              </NButton>
            )
          }}
        </NTooltip>
      </NSpace>
    )
  }
})
