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

import { defineComponent, PropType } from 'vue'
import { NModal } from 'naive-ui'
import { useI18n } from 'vue-i18n'
import type { ConnectionContextReq } from '@/service/modules/ai/types'
import FieldLineagePanel from './field-lineage-panel'
import styles from './field-lineage.module.scss'

const props = {
  show: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  script: {
    type: String as PropType<string>,
    default: ''
  },
  connections: {
    type: Object as PropType<ConnectionContextReq | null>,
    default: null
  },
  projectCode: {
    type: Number as PropType<number>,
    required: true as const
  },
  taskCode: {
    type: Number as PropType<number>,
    default: undefined
  },
  // proposal: the script proposed by the assistant with the changes of the user, editor: the script in the editor
  of: {
    type: String as PropType<'proposal' | 'editor'>,
    default: 'editor'
  }
}

/**
 * The field mapping of a script in a dialog, the fields are read when it opens.
 */
export default defineComponent({
  name: 'FieldLineageModal',
  props,
  emits: ['update:show'],
  setup(props, { emit }) {
    const { t } = useI18n()
    return () => (
      <NModal
        show={props.show}
        onUpdateShow={(value: boolean) => emit('update:show', value)}
        preset='card'
        closable
        closeOnEsc
        style={{ width: 'min(1400px, 92vw)' }}
        title={t('project.node.ai_lineage_title')}
        segmented={{ content: true }}
      >
        {{
          'header-extra': () => (
            <span class={styles.muted}>
              {t(
                props.of === 'proposal'
                  ? 'project.node.ai_lineage_of_proposal'
                  : 'project.node.ai_lineage_of_editor'
              )}
            </span>
          ),
          default: () =>
            // mounted only when open: the fields are read then
            props.show ? (
              <FieldLineagePanel
                script={props.script}
                connections={props.connections}
                projectCode={props.projectCode}
                taskCode={props.taskCode}
                height='calc(100vh - 320px)'
              />
            ) : null
        }}
      </NModal>
    )
  }
})
