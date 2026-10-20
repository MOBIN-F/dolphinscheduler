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

import { defineComponent, PropType, ref } from 'vue'
import { NButton, NIcon, NTooltip } from 'naive-ui'
import { ThunderboltOutlined } from '@vicons/antd'
import { useI18n } from 'vue-i18n'
import { generateTaskName } from '@/service/modules/seatunnel-sync'
import { useTaskNodeStore } from '@/store/project/task-node'
import type { INodeData } from '../types'

/**
 * The generated name with a suffix when another task of the workflow has it: name, name_2, name_3...
 */
function unique(name: string): string {
  const taken = new Set(
    useTaskNodeStore().getPreTaskOptions.map((option) => String(option.label))
  )
  let result = name
  for (let i = 2; taken.has(result); i++) {
    result = `${name}_${i}`
  }
  return result
}

const scriptOf = (model: INodeData) =>
  model.useCustom ? (model.rawScript || '').trim() : ''

/**
 * Name the task from its config, the error is shown by the request interceptor unless silent
 */
export async function fillTaskName(model: INodeData, silent = false) {
  const script = scriptOf(model)
  if (!script) return false
  try {
    const name = await generateTaskName(script)
    if (!name) return false
    model.name = unique(name)
    return true
  } catch (e) {
    if (!silent) throw e
    return false
  }
}

/**
 * The button in the name field of a SeaTunnel task
 */
export const TaskNameButton = defineComponent({
  name: 'SeatunnelTaskNameButton',
  props: {
    model: {
      type: Object as PropType<INodeData>,
      required: true as const
    },
    readonly: {
      type: Boolean,
      default: false
    }
  },
  setup(props) {
    const { t } = useI18n()
    const loading = ref(false)
    const onClick = async () => {
      loading.value = true
      try {
        if (await fillTaskName(props.model)) {
          window.$message.success(t('project.node.task_name_generated'))
        }
      } catch (e) {
        // Shown by the request interceptor
      } finally {
        loading.value = false
      }
    }
    return () => (
      <NTooltip>
        {{
          trigger: () => (
            <NButton
              text
              size='small'
              type='primary'
              loading={loading.value}
              disabled={props.readonly || !scriptOf(props.model)}
              onClick={onClick}
            >
              {{
                icon: () => (
                  <NIcon>
                    <ThunderboltOutlined />
                  </NIcon>
                ),
                default: () => t('project.node.task_name_generate')
              }}
            </NButton>
          ),
          default: () => (
            <div style={{ maxWidth: '360px' }}>
              <div>{t('project.node.task_name_rule')}</div>
              <div style={{ marginTop: '4px', opacity: 0.8 }}>
                {t('project.node.task_name_example')}
              </div>
            </div>
          )
        }}
      </NTooltip>
    )
  }
})
