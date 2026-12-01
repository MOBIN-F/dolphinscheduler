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

import { computed, defineComponent, PropType, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { useRouter } from 'vue-router'
import {
  NAlert,
  NButton,
  NCheckbox,
  NForm,
  NFormItem,
  NSelect,
  NSpace,
  NSpin,
  NTag
} from 'naive-ui'
import Modal from '@/components/modal'
import { ProjectList } from '@/service/modules/projects/types'
import { queryProjectCreatedAndAuthorizedByUser } from '@/service/modules/projects'
import {
  checkWorkflowMigration,
  migrateWorkflows
} from '@/service/modules/workflow-definition'
import type {
  WorkflowMigrationInstance,
  WorkflowMigrationReport,
  WorkflowMigrationResult
} from '@/service/modules/workflow-definition/types'

const props = {
  show: {
    type: Boolean as PropType<boolean>,
    default: false
  },
  codes: {
    type: Array as PropType<Array<string | number>>,
    default: []
  },
  projectCode: {
    type: Number as PropType<number>,
    required: true as const
  }
}

/**
 * Moves workflows to another project: the check first, then the move. The codes are kept, the running jobs go on.
 */
export default defineComponent({
  name: 'WorkflowMigrateModal',
  props,
  emits: ['update:show', 'updateList'],
  setup(props, ctx) {
    const { t } = useI18n()
    const router = useRouter()
    const projects = ref<ProjectList[]>([])
    const targetProjectCode = ref<number | null>(null)
    const report = ref<WorkflowMigrationReport | null>(null)
    const result = ref<WorkflowMigrationResult | null>(null)
    const checking = ref(false)
    const saving = ref(false)
    const copyParameters = ref(true)

    const projectOptions = computed(() =>
      projects.value
        .filter((project) => project.code !== props.projectCode)
        .map((project) => ({ label: project.name, value: project.code }))
    )

    const reset = () => {
      targetProjectCode.value = null
      report.value = null
      result.value = null
      copyParameters.value = true
    }

    watch(
      () => props.show,
      (show) => {
        if (!show) return
        reset()
        queryProjectCreatedAndAuthorizedByUser().then(
          (res: Array<ProjectList>) => (projects.value = res)
        )
      }
    )

    const check = async () => {
      if (!targetProjectCode.value) return
      checking.value = true
      report.value = null
      try {
        report.value = await checkWorkflowMigration(
          {
            codes: props.codes.join(','),
            targetProjectCode: targetProjectCode.value
          },
          props.projectCode
        )
      } finally {
        checking.value = false
      }
    }
    watch(targetProjectCode, check)

    const close = () => {
      const moved = !!result.value
      ctx.emit('update:show', false)
      if (moved) ctx.emit('updateList')
    }

    const confirm = async () => {
      if (result.value) {
        close()
        return
      }
      if (!report.value?.migratable || !targetProjectCode.value) return
      saving.value = true
      try {
        result.value = await migrateWorkflows(
          {
            codes: props.codes.join(','),
            targetProjectCode: targetProjectCode.value,
            copyProjectParameters: copyParameters.value
          },
          props.projectCode
        )
        window.$message.success(t('project.workflow.migrate_success'))
      } finally {
        saving.value = false
      }
    }

    const openInstance = (instance: WorkflowMigrationInstance) => {
      // the running instance stays in the source project until it ends
      const route = router.resolve({
        name: 'workflow-instance-detail',
        params: { projectCode: props.projectCode, id: instance.id },
        query: { code: instance.workflowCode }
      })
      window.open(route.href, '_blank')
    }

    return {
      t,
      projectOptions,
      targetProjectCode,
      report,
      result,
      checking,
      saving,
      copyParameters,
      close,
      confirm,
      openInstance
    }
  },
  render() {
    const t = this.t
    const report = this.report
    const result = this.result

    const renderInstances = (instances: WorkflowMigrationInstance[]) => (
      <NSpace size='small'>
        {instances.map((instance) => (
          <NButton
            text
            type='primary'
            size='small'
            onClick={() => this.openInstance(instance)}
          >
            {instance.name}
            {instance.state ? ` (${instance.state})` : ''}
          </NButton>
        ))}
      </NSpace>
    )

    const renderReport = (report: WorkflowMigrationReport) => (
      <NSpace vertical size='small'>
        {report.blockers.length ? (
          <NAlert type='error' title={t('project.workflow.migrate_blocked')}>
            <ul>
              {report.blockers.map((blocker) => (
                <li>
                  {t(`project.workflow.migrate_blocker_${blocker.type}`, {
                    detail: blocker.detail
                  })}
                </li>
              ))}
            </ul>
          </NAlert>
        ) : (
          <NAlert type='success' showIcon={false}>
            {t('project.workflow.migrate_summary', {
              workflows: report.workflows.length,
              tasks: report.taskCount,
              instances: report.endedInstanceCount,
              target: report.targetProjectName
            })}
          </NAlert>
        )}
        {report.missingParameters.length ||
        report.differentParameters.length ||
        report.sourceTaskGroups.length ? (
          <NAlert type='warning' title={t('project.workflow.migrate_confirm')}>
            {report.missingParameters.length ? (
              <div>
                <div>
                  {t('project.workflow.migrate_missing_parameters')}
                  {report.missingParameters.map((parameter) => (
                    <NTag size='small' bordered={false} style='margin: 2px'>
                      {parameter.name} = {parameter.sourceValue}
                    </NTag>
                  ))}
                </div>
                <NCheckbox v-model:checked={this.copyParameters}>
                  {t('project.workflow.migrate_copy_parameters', {
                    target: report.targetProjectName
                  })}
                </NCheckbox>
              </div>
            ) : null}
            {report.differentParameters.length ? (
              <div>
                {t('project.workflow.migrate_different_parameters')}
                {report.differentParameters.map((parameter) => (
                  <NTag size='small' bordered={false} style='margin: 2px'>
                    {parameter.name}: {parameter.sourceValue} →{' '}
                    {parameter.targetValue}
                  </NTag>
                ))}
              </div>
            ) : null}
            {report.sourceTaskGroups.length ? (
              <div>
                {t('project.workflow.migrate_task_groups')}
                {report.sourceTaskGroups.map((group) => (
                  <NTag size='small' bordered={false} style='margin: 2px'>
                    {group.taskName} → {group.taskGroupName}
                  </NTag>
                ))}
              </div>
            ) : null}
          </NAlert>
        ) : null}
        {report.runningInstances.length ||
        report.workflows.some((workflow) => workflow.scheduleOnline) ||
        report.dependents.length ? (
          <NAlert type='info' title={t('project.workflow.migrate_notices')}>
            {report.runningInstances.length ? (
              <div>
                {t('project.workflow.migrate_running', {
                  n: report.runningInstances.length,
                  source: report.sourceProjectName
                })}
                {renderInstances(report.runningInstances)}
              </div>
            ) : null}
            {report.workflows.some((workflow) => workflow.scheduleOnline) ? (
              <div>
                {t('project.workflow.migrate_schedules', {
                  names: report.workflows
                    .filter((workflow) => workflow.scheduleOnline)
                    .map((workflow) => workflow.name)
                    .join(', ')
                })}
              </div>
            ) : null}
            {report.dependents.length ? (
              <div>
                {t('project.workflow.migrate_dependents')}
                {report.dependents.map((dependent) => (
                  <NTag size='small' bordered={false} style='margin: 2px'>
                    {dependent.projectName} / {dependent.taskName}
                  </NTag>
                ))}
              </div>
            ) : null}
          </NAlert>
        ) : null}
      </NSpace>
    )

    const renderResult = (result: WorkflowMigrationResult) => (
      <NSpace vertical size='small'>
        <NAlert type='success' title={t('project.workflow.migrate_success')}>
          {t('project.workflow.migrate_result', {
            workflows: result.workflowCount,
            tasks: result.taskCount,
            instances: result.endedInstanceCount,
            dependents: result.dependentCount,
            schedules: result.rescheduledCount
          })}
          {result.copiedParameters.length ? (
            <div>
              {t('project.workflow.migrate_copied_parameters', {
                names: result.copiedParameters.join(', ')
              })}
            </div>
          ) : null}
        </NAlert>
        {result.runningInstances.length ? (
          <NAlert type='info' showIcon={false}>
            {t('project.workflow.migrate_running_after', {
              n: result.runningInstances.length
            })}
            {renderInstances(result.runningInstances)}
          </NAlert>
        ) : null}
        {result.scheduleErrors.length ? (
          <NAlert
            type='error'
            title={t('project.workflow.migrate_schedule_errors')}
          >
            <ul>
              {result.scheduleErrors.map((error) => (
                <li>{error}</li>
              ))}
            </ul>
          </NAlert>
        ) : null}
      </NSpace>
    )

    return (
      <Modal
        show={this.$props.show}
        title={t('project.workflow.migrate_title')}
        width='720px'
        onCancel={this.close}
        onConfirm={this.confirm}
        cancelShow={!result}
        confirmText={
          result
            ? t('project.workflow.migrate_close')
            : t('project.workflow.migrate_confirm_button')
        }
        confirmDisabled={!result && !report?.migratable}
        confirmLoading={this.saving}
      >
        <NSpace vertical>
          {result ? null : (
            <NForm>
              <NFormItem label={t('project.workflow.migrate_target')}>
                <NSelect
                  options={this.projectOptions}
                  v-model:value={this.targetProjectCode}
                  placeholder={t('project.workflow.project_tips')}
                  filterable
                />
              </NFormItem>
            </NForm>
          )}
          <NSpin show={this.checking}>
            {result
              ? renderResult(result)
              : report
              ? renderReport(report)
              : null}
          </NSpin>
        </NSpace>
      </Modal>
    )
  }
})
