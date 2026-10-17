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
  onBeforeUnmount,
  PropType,
  ref,
  watch
} from 'vue'
import {
  NButton,
  NEmpty,
  NPopconfirm,
  NRadioButton,
  NRadioGroup,
  NSpace,
  NSpin,
  NTag
} from 'naive-ui'
import { useI18n } from 'vue-i18n'
import * as monaco from 'monaco-editor'
// Configures the monaco workers
import '@/components/monaco-editor'
import { useThemeStore } from '@/store/theme/theme'
import { scriptOf } from './use-script-history'
import type { ScriptHistory } from './use-script-history'
import styles from './index.module.scss'

const props = {
  history: {
    type: Object as PropType<ScriptHistory>,
    required: true as const
  },
  // The script in the editor, including the changes not saved yet
  current: {
    type: String as PropType<string>,
    default: ''
  },
  // The version of the task currently saved
  savedVersion: {
    type: Number as PropType<number>
  },
  readonly: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  height: {
    type: String as PropType<string>,
    default: 'calc(100vh - 300px)'
  },
  language: {
    type: String as PropType<string>,
    default: 'shell'
  }
}

/**
 * The saved versions of the script: a version is compared with the editor or the version before, and can be restored
 * to the editor.
 */
export default defineComponent({
  name: 'ScriptHistoryPanel',
  props,
  emits: ['restore'],
  setup(props, { emit }) {
    const { t } = useI18n()
    const themeStore = useThemeStore()
    const history = props.history
    const container = ref<HTMLElement>()
    const sideBySide = ref(true)
    let editor: monaco.editor.IStandaloneDiffEditor | null = null
    let originalModel: monaco.editor.ITextModel | null = null
    let modifiedModel: monaco.editor.ITextModel | null = null

    const selectedScript = computed(() =>
      scriptOf(history.selectedVersion.value)
    )
    // Older on the left: the selected version | the editor, or the version before | the selected version
    const sides = computed(() =>
      history.compareWith.value === 'current'
        ? {
            original: selectedScript.value,
            modified: props.current,
            originalLabel: `V${history.selected.value}`,
            modifiedLabel: t('project.node.history_compare_current')
          }
        : {
            original: scriptOf(history.previousVersion.value),
            modified: selectedScript.value,
            originalLabel: history.previousVersion.value
              ? `V${history.previousVersion.value.version}`
              : '',
            modifiedLabel: `V${history.selected.value}`
          }
    )

    const disposeEditor = () => {
      editor?.dispose()
      originalModel?.dispose()
      modifiedModel?.dispose()
      editor = null
      originalModel = null
      modifiedModel = null
    }

    const createEditor = (element: HTMLElement) => {
      editor = monaco.editor.createDiffEditor(element, {
        automaticLayout: true,
        readOnly: true,
        originalEditable: false,
        renderSideBySide: sideBySide.value,
        theme: themeStore.darkTheme ? 'vs-dark' : 'vs',
        scrollBeyondLastLine: false
      })
      originalModel = monaco.editor.createModel(
        sides.value.original,
        props.language
      )
      modifiedModel = monaco.editor.createModel(
        sides.value.modified,
        props.language
      )
      editor.setModel({ original: originalModel, modified: modifiedModel })
    }

    // The container is not rendered while there is no version
    watch(container, (element) => {
      disposeEditor()
      if (element) createEditor(element)
    })
    onBeforeUnmount(disposeEditor)

    watch(
      () => sides.value.original,
      (value) => originalModel?.setValue(value)
    )
    watch(
      () => sides.value.modified,
      (value) => modifiedModel?.setValue(value)
    )
    watch(sideBySide, (value) =>
      editor?.updateOptions({ renderSideBySide: value })
    )

    const restorable = computed(
      () =>
        !props.readonly &&
        !!history.selectedVersion.value &&
        !!selectedScript.value &&
        selectedScript.value !== props.current
    )

    const renderNote = () => {
      const version = history.selectedVersion.value
      if (!version) return null
      if (!selectedScript.value) {
        return (
          <div class={styles.note}>{t('project.node.history_no_script')}</div>
        )
      }
      if (
        history.compareWith.value === 'previous' &&
        !history.previousVersion.value &&
        !history.hasMore.value
      ) {
        return (
          <div class={styles.note}>{t('project.node.history_no_previous')}</div>
        )
      }
      return null
    }

    const renderList = () => (
      <div class={styles.list}>
        {history.versions.value.map((item) => (
          <div
            key={item.version}
            class={[
              styles.item,
              item.version === history.selected.value && styles.active
            ]}
            onClick={() => history.select(item.version)}
          >
            <div class={styles['item-title']}>
              <span>V{item.version}</span>
              {item.version === props.savedVersion && (
                <NTag size='tiny' type='info' bordered={false}>
                  {t('project.node.history_saved_version')}
                </NTag>
              )}
            </div>
            <div class={styles['item-time']}>{item.operateTime}</div>
          </div>
        ))}
        {history.hasMore.value && (
          <NButton
            size='tiny'
            quaternary
            block
            loading={history.loading.value}
            onClick={() => history.loadMore()}
          >
            {t('project.node.history_load_more')}
          </NButton>
        )}
      </div>
    )

    // No version loaded: still loading, failed or none saved yet
    const empty = computed(() => !history.versions.value.length)

    return () => (
      <div class={styles.panel}>
        <div class={styles.header}>
          <span class={styles.title}>{t('project.node.history_title')}</span>
          <NSpace size='small' align='center'>
            <NRadioGroup size='small' v-model:value={history.compareWith.value}>
              <NRadioButton value='current'>
                {t('project.node.history_compare_current')}
              </NRadioButton>
              <NRadioButton value='previous'>
                {t('project.node.history_compare_previous')}
              </NRadioButton>
            </NRadioGroup>
            <NButton
              size='small'
              quaternary
              onClick={() => (sideBySide.value = !sideBySide.value)}
            >
              {t(
                sideBySide.value
                  ? 'project.node.ai_inline_view'
                  : 'project.node.ai_side_by_side_view'
              )}
            </NButton>
            {!props.readonly && (
              <NPopconfirm
                onPositiveClick={() => emit('restore', selectedScript.value)}
              >
                {{
                  trigger: () => (
                    <NButton
                      size='small'
                      type='primary'
                      disabled={!restorable.value}
                    >
                      {t('project.node.history_restore')}
                    </NButton>
                  ),
                  default: () =>
                    t('project.node.history_restore_confirm', {
                      version: history.selected.value
                    })
                }}
              </NPopconfirm>
            )}
            <NButton size='small' onClick={() => history.close()}>
              {t('project.node.history_close')}
            </NButton>
          </NSpace>
        </div>
        <div class={styles.body} style={{ height: props.height }}>
          {empty.value ? (
            <NSpin class={styles.empty} show={history.loading.value}>
              {!history.loading.value && (
                <NEmpty
                  description={t(
                    history.failed.value
                      ? 'project.node.history_load_failed'
                      : 'project.node.history_empty'
                  )}
                />
              )}
            </NSpin>
          ) : (
            <>
              <div class={styles.side}>{renderList()}</div>
              <div class={styles.diff}>
                <div class={styles.labels}>
                  <span>{sides.value.originalLabel}</span>
                  <span>{sides.value.modifiedLabel}</span>
                </div>
                {renderNote()}
                <div ref={container} class={styles.editor} />
              </div>
            </>
          )}
        </div>
      </div>
    )
  }
})
