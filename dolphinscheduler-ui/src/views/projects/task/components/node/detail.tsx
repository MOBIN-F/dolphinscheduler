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
  defineComponent,
  ref,
  watch,
  inject,
  Ref,
  unref,
  computed,
  onBeforeUnmount
} from 'vue'
import { useI18n } from 'vue-i18n'
import Form from '@/components/form'
import { useTask } from './use-task'
import { useTaskNodeStore } from '@/store/project/task-node'
import AiChatPanel from '@/components/ai-assistant/chat-panel'
import SeatunnelContextBar from './seatunnel-ai/context-bar'
import AiDiffPanel from '@/components/ai-assistant/diff-panel'
import FieldLineageModal from '@/components/ai-assistant/field-lineage-modal'
import { useAiStatus } from '@/components/ai-assistant/use-ai-status'
import { useSeatunnelAi } from './seatunnel-ai/use-seatunnel-ai'
import { NButton } from 'naive-ui'
import ScriptHistoryPanel from './script-history/history-panel'
import { useScriptHistory } from './script-history/use-script-history'
import styles from './script-history/index.module.scss'
import contextStyles from './seatunnel-ai/context-bar.module.scss'
import type { ITaskData, EditWorkflowDefinition } from './types'

interface IDetailPanel {
  projectCode: number
  data: ITaskData
  readonly: false
  from: number
  detailRef?: Ref
  definition?: EditWorkflowDefinition
}

const NodeDetail = defineComponent({
  name: 'NodeDetail',
  emits: ['taskTypeChange'],
  setup(props, { expose, emit }) {
    const taskStore = useTaskNodeStore()

    const formRef = ref()
    const detailData: IDetailPanel = inject('data') || {
      projectCode: 0,
      data: {
        taskType: 'SHELL'
      },
      readonly: false,
      from: 0
    }
    const { data, projectCode, from, readonly, definition } = unref(detailData)

    const { elementsRef, rulesRef, model } = useTask({
      data,
      projectCode,
      from,
      readonly,
      definition
    })
    watch(
      () => model.taskType,
      async (taskType) => {
        taskStore.updateName(model.name || '')
        emit('taskTypeChange', taskType)
      }
    )

    // Show the script editor on the left and the other settings on the right
    const splitPaths = computed(() =>
      model.taskType === 'SEATUNNEL' ? ['rawScript', 'resourceList'] : []
    )

    // With the AI assistant: settings | AI chat | script editor (or the diff of the AI proposal)
    const { t } = useI18n()
    const aiStatus = useAiStatus()
    // A read-only node, e.g. in a workflow instance, shows the same layout with the saved conversation only
    const seatunnelAiEnabled = computed(
      () => model.taskType === 'SEATUNNEL' && !!aiStatus.value?.enabled
    )
    const seatunnelAi = useSeatunnelAi(
      model,
      projectCode,
      data.code,
      !!unref(readonly)
    )
    // Load the saved conversation of the task once the assistant is shown
    watch(
      seatunnelAiEnabled,
      (enabled) => {
        if (enabled) seatunnelAi.load()
      },
      { immediate: true }
    )
    onBeforeUnmount(() => seatunnelAi.dispose())

    const renderAiChat = () => (
      <AiChatPanel
        session={seatunnelAi}
        // The name of the task is above the chat
        height='calc(100vh - 300px)'
        title={t('project.node.ai_seatunnel_title')}
        placeholder={t('project.node.ai_seatunnel_placeholder')}
        examples={[
          t('project.node.ai_seatunnel_example_1'),
          t('project.node.ai_seatunnel_example_2'),
          t('project.node.ai_seatunnel_example_3')
        ]}
        header={() => (
          <SeatunnelContextBar
            context={seatunnelAi.connections}
            session={seatunnelAi}
            projectCode={projectCode}
            taskCode={data.code}
            readonly={!!unref(readonly)}
          />
        )}
        welcome={
          seatunnelAi.connections.state.connections.length
            ? () => (
                <ol class={contextStyles.guide}>
                  <li>{t('project.node.ai_guide_step_1')}</li>
                  <li>{t('project.node.ai_guide_step_2')}</li>
                  <li>
                    {t('project.node.ai_guide_step_3_before')}
                    <b>{t('project.node.ai_sync_button')}</b>
                    {t('project.node.ai_guide_step_3_after')}
                  </li>
                </ol>
              )
            : undefined
        }
      />
    )
    const renderAiDiff = () => {
      const proposal = seatunnelAi.pending.value?.proposal
      return proposal ? (
        <AiDiffPanel
          original={model.useCustom ? model.rawScript || '' : ''}
          proposal={proposal}
          projectCode={projectCode}
          taskCode={data.code}
          connections={seatunnelAi.connections.toContext()}
          onAccept={(script: string) => seatunnelAi.accept(script)}
          onReject={() => seatunnelAi.reject()}
        />
      ) : null
    }

    // The saved versions of the script, compared with the editor or restored to it
    const scriptHistory = useScriptHistory(projectCode, data.code)
    const onRestore = (script: string) => {
      model.useCustom = true
      model.rawScript = script
      scriptHistory.close()
      window.$message.info(t('project.node.history_restored'))
    }
    // The fields of the script in the editor from the sources to the sinks, in a dialog
    const lineageVisible = ref(false)
    const renderScriptHeader = () => (
      <div class={styles.toolbar}>
        {seatunnelAiEnabled.value ? (
          <NButton
            size='tiny'
            secondary
            onClick={() => (lineageVisible.value = true)}
          >
            {t('project.node.ai_lineage_button')}
          </NButton>
        ) : null}
        <NButton
          size='tiny'
          secondary
          disabled={!!seatunnelAi.pending.value?.proposal}
          onClick={() => scriptHistory.open()}
        >
          {t('project.node.history_title')}
        </NButton>
      </div>
    )
    // The proposal of the AI assistant first, then the history
    const renderSplitOverlay = () =>
      (seatunnelAiEnabled.value ? renderAiDiff() : null) ||
      (scriptHistory.visible.value ? (
        <ScriptHistoryPanel
          history={scriptHistory}
          current={model.useCustom ? model.rawScript || '' : ''}
          savedVersion={(data as any).version}
          readonly={!!unref(readonly)}
          onRestore={onRestore}
        />
      ) : null)

    // A generated name clears the error of the empty name
    watch(
      () => model.name,
      (name) => {
        if (model.taskType !== 'SEATUNNEL' || !name) return
        formRef.value
          ?.validate(undefined, (rule: { key?: string }) => rule.key === 'name')
          .catch(() => undefined)
      }
    )

    expose(formRef)

    return () => (
      <>
        <Form
          ref={formRef}
          meta={{
            model,
            rules: rulesRef.value,
            elements: elementsRef.value,
            disabled: unref(readonly)
          }}
          layout={{
            xGap: 10
          }}
          splitPaths={splitPaths.value}
          middle={seatunnelAiEnabled.value ? renderAiChat : undefined}
          middlePaths={['name']}
          collapsibleSettings={
            seatunnelAiEnabled.value
              ? {
                  title: t('project.node.settings_title'),
                  tip: t('project.node.settings_expand_tip')
                }
              : undefined
          }
          splitOverlay={
            model.taskType === 'SEATUNNEL' ? renderSplitOverlay : undefined
          }
          splitHeader={
            model.taskType === 'SEATUNNEL' ? renderScriptHeader : undefined
          }
        />
        {seatunnelAiEnabled.value ? (
          <FieldLineageModal
            show={lineageVisible.value}
            onUpdate:show={(value: boolean) => (lineageVisible.value = value)}
            script={model.useCustom ? model.rawScript || '' : ''}
            connections={seatunnelAi.connections.toContext()}
            projectCode={projectCode}
            taskCode={data.code}
            of='editor'
          />
        ) : null}
      </>
    )
  }
})

export default NodeDetail
