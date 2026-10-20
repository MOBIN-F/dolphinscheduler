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

package org.apache.dolphinscheduler.api.service.seatunnel;

import org.apache.dolphinscheduler.ai.config.AiProperties;
import org.apache.dolphinscheduler.ai.connection.ConnectionBrowser;
import org.apache.dolphinscheduler.ai.connection.ConnectionType;
import org.apache.dolphinscheduler.ai.connection.KafkaConnectionBrowser;
import org.apache.dolphinscheduler.ai.connection.SeatunnelConnection;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.DeclaredObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.LineageMode;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.LineageSide;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.ParsedJob;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.PluginEnd;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.Relation;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.ResolvedObject;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelLineage;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelLineageParser;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.SeatunnelTaskNamer;
import org.apache.dolphinscheduler.ai.seatunnel.lineage.TableId;
import org.apache.dolphinscheduler.ai.security.HostGuard;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncFilters;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncQueryRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRefreshResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRelationVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncSummary;
import org.apache.dolphinscheduler.api.enums.Status;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ProjectService;
import org.apache.dolphinscheduler.api.service.impl.BaseServiceImpl;
import org.apache.dolphinscheduler.api.utils.PageInfo;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;
import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncTask;
import org.apache.dolphinscheduler.dao.entity.TaskDefinition;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.entity.WorkflowTaskRelation;
import org.apache.dolphinscheduler.dao.mapper.TaskDefinitionMapper;
import org.apache.dolphinscheduler.dao.mapper.WorkflowTaskRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncQuery;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncRelationRow;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncTaskDao;
import org.apache.dolphinscheduler.plugin.storage.api.StorageOperator;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

@Service
@Slf4j
public class SeatunnelSyncServiceImpl extends BaseServiceImpl implements SeatunnelSyncService {

    private static final String SEATUNNEL = "SEATUNNEL";
    private static final int MAX_RELATIONS_PER_TASK = 20000;
    private static final int MAX_PROBLEMS = 20;
    private static final int MAX_MESSAGE_LENGTH = 2000;
    private static final int TOP_OBJECTS = 10;
    private static final int MAX_EXPORT_ROWS = 200000;
    private static final int MAX_CONFIG_LINES = 100000;

    private final SeatunnelSyncRelationDao relationDao;
    private final SeatunnelSyncTaskDao syncTaskDao;
    private final TaskDefinitionMapper taskDefinitionMapper;
    private final WorkflowTaskRelationMapper workflowTaskRelationMapper;
    private final ProjectService projectService;
    private final SeatunnelConnectionService connectionService;
    private final List<ConnectionBrowser> browsers;
    private final AiProperties aiProperties;
    private final ObjectProvider<StorageOperator> storageOperator;
    private final TransactionTemplate transactionTemplate;
    private final AtomicBoolean refreshing = new AtomicBoolean(false);

    public SeatunnelSyncServiceImpl(SeatunnelSyncRelationDao relationDao, SeatunnelSyncTaskDao syncTaskDao,
                                    TaskDefinitionMapper taskDefinitionMapper,
                                    WorkflowTaskRelationMapper workflowTaskRelationMapper,
                                    ProjectService projectService, SeatunnelConnectionService connectionService,
                                    List<ConnectionBrowser> browsers, AiProperties aiProperties,
                                    ObjectProvider<StorageOperator> storageOperator,
                                    TransactionTemplate transactionTemplate) {
        this.relationDao = relationDao;
        this.syncTaskDao = syncTaskDao;
        this.taskDefinitionMapper = taskDefinitionMapper;
        this.workflowTaskRelationMapper = workflowTaskRelationMapper;
        this.projectService = projectService;
        this.connectionService = connectionService;
        this.browsers = new ArrayList<>(browsers);
        // The Kafka browser is a bean of the AI assistant only
        if (this.browsers.stream().noneMatch(browser -> browser.supports(ConnectionType.KAFKA))) {
            this.browsers.add(new KafkaConnectionBrowser(aiProperties.getConnection().getTimeout()));
        }
        this.aiProperties = aiProperties;
        this.storageOperator = storageOperator;
        this.transactionTemplate = transactionTemplate;
    }

    @Override
    public PageInfo<SeatunnelSyncRelationVO> relations(User loginUser, SeatunnelSyncQueryRequest request,
                                                       int pageNo, int pageSize) {
        Optional<SeatunnelSyncQuery> query = query(loginUser, request);
        PageInfo<SeatunnelSyncRelationVO> page = new PageInfo<>(pageNo, pageSize);
        if (!query.isPresent()) {
            return page;
        }
        List<SeatunnelSyncRelationVO> rows;
        int total;
        if (request.isFold()) {
            List<SeatunnelSyncRelationVO> folded = fold(relationDao.queryRelationList(query.get()));
            total = folded.size();
            int from = Math.min((pageNo - 1) * pageSize, total);
            rows = new ArrayList<>(folded.subList(from, Math.min(from + pageSize, total)));
        } else {
            com.baomidou.mybatisplus.core.metadata.IPage<SeatunnelSyncRelationRow> result =
                    relationDao.queryRelations(query.get(), pageNo, pageSize);
            total = (int) result.getTotal();
            rows = result.getRecords().stream().map(SeatunnelSyncServiceImpl::toVO).collect(Collectors.toList());
        }
        addRuns(rows);
        page.setTotal(total);
        page.setTotalList(rows);
        return page;
    }

    @Override
    public SeatunnelSyncSummary summary(User loginUser, SeatunnelSyncQueryRequest request) {
        SeatunnelSyncSummary summary = new SeatunnelSyncSummary();
        Optional<SeatunnelSyncQuery> query = query(loginUser, request);
        if (!query.isPresent()) {
            return summary;
        }
        List<SeatunnelSyncRelationRow> rows = relationDao.queryRelationList(query.get());
        Map<Long, SeatunnelSyncRelationRow> tasks = new LinkedHashMap<>();
        Set<String> sourceObjects = new HashSet<>();
        Set<String> sinkObjects = new HashSet<>();
        Map<String, SeatunnelSyncSummary.InstanceStat> instances = new LinkedHashMap<>();
        Map<String, Set<Long>> instanceTasks = new HashMap<>();
        Map<String, Set<String>> instanceSources = new HashMap<>();
        Map<String, Set<String>> instanceSinks = new HashMap<>();
        Map<String, SeatunnelSyncSummary.ObjectStat> objects = new LinkedHashMap<>();
        Map<String, Set<Long>> objectTasks = new HashMap<>();
        for (SeatunnelSyncRelationRow row : rows) {
            tasks.putIfAbsent(row.getTaskCode(), row);
            boolean sourceKnown = row.getStale() == null || row.getStale() != SeatunnelSyncRelation.UNEXPANDED;
            String source = objectKey(row.getSourceCategory(), row.getSourceAddress(), row.getSourceDatabaseName(),
                    row.getSourceObjectName());
            String sink = objectKey(row.getSinkCategory(), row.getSinkAddress(), row.getSinkDatabaseName(),
                    row.getSinkObjectName());
            if (sourceKnown && !"OTHER".equals(row.getSourceCategory())) {
                sourceObjects.add(source);
                addObject(objects, objectTasks, row.getSourceCategory(), row.getSourceAddress(),
                        row.getSourceDatabaseName(), row.getSourceObjectName(), row.getTaskCode());
            }
            if (!"OTHER".equals(row.getSinkCategory())) {
                sinkObjects.add(sink);
            }
            for (int side = 0; side < 2; side++) {
                String category = side == 0 ? row.getSourceCategory() : row.getSinkCategory();
                String address = side == 0 ? row.getSourceAddress() : row.getSinkAddress();
                if ("OTHER".equals(category) || address == null || address.isEmpty()) {
                    continue;
                }
                String key = category + "|" + address;
                SeatunnelSyncSummary.InstanceStat stat = instances.computeIfAbsent(key, k -> {
                    SeatunnelSyncSummary.InstanceStat instance = new SeatunnelSyncSummary.InstanceStat();
                    instance.setCategory(category);
                    instance.setAddress(address);
                    return instance;
                });
                String connKey = side == 0 ? row.getSourceConnKey() : row.getSinkConnKey();
                if (stat.getConnKey() == null && connKey != null) {
                    stat.setConnKey(connKey);
                }
                instanceTasks.computeIfAbsent(key, k -> new HashSet<>()).add(row.getTaskCode());
                if (side == 0 && sourceKnown) {
                    instanceSources.computeIfAbsent(key, k -> new HashSet<>()).add(source);
                } else if (side == 1) {
                    instanceSinks.computeIfAbsent(key, k -> new HashSet<>()).add(sink);
                }
            }
        }
        for (Map.Entry<String, SeatunnelSyncSummary.InstanceStat> entry : instances.entrySet()) {
            SeatunnelSyncSummary.InstanceStat stat = entry.getValue();
            stat.setTaskCount(instanceTasks.getOrDefault(entry.getKey(), Collections.emptySet()).size());
            stat.setSourceObjectCount(instanceSources.getOrDefault(entry.getKey(), Collections.emptySet()).size());
            stat.setSinkObjectCount(instanceSinks.getOrDefault(entry.getKey(), Collections.emptySet()).size());
        }
        summary.setTaskCount(tasks.size());
        summary.setOnlineTaskCount((int) tasks.values().stream()
                .filter(row -> Integer.valueOf(1).equals(row.getReleaseState())).count());
        summary.setOutdatedTaskCount((int) tasks.values().stream().filter(SeatunnelSyncServiceImpl::outdated)
                .count());
        summary.setProblemTaskCount((int) tasks.values().stream()
                .filter(row -> row.getRefreshStatus() != null && !SeatunnelSyncTask.OK.equals(row.getRefreshStatus()))
                .count());
        summary.setLastRefreshTime(tasks.values().stream().map(SeatunnelSyncRelationRow::getRefreshTime)
                .filter(Objects::nonNull).max(Comparator.naturalOrder()).orElse(null));
        summary.setSourceObjectCount(sourceObjects.size());
        summary.setSinkObjectCount(sinkObjects.size());
        summary.setInstanceCount(instances.size());
        summary.setInstances(instances.values().stream()
                .sorted(Comparator.comparing(SeatunnelSyncSummary.InstanceStat::getTaskCount).reversed()
                        .thenComparing(SeatunnelSyncSummary.InstanceStat::getCategory)
                        .thenComparing(SeatunnelSyncSummary.InstanceStat::getAddress))
                .collect(Collectors.toList()));
        for (Map.Entry<String, SeatunnelSyncSummary.ObjectStat> entry : objects.entrySet()) {
            entry.getValue().setTaskCount(objectTasks.get(entry.getKey()).size());
        }
        summary.setTopObjects(objects.values().stream()
                .sorted(Comparator.comparing(SeatunnelSyncSummary.ObjectStat::getTaskCount).reversed())
                .limit(TOP_OBJECTS).collect(Collectors.toList()));
        return summary;
    }

    @Override
    public SeatunnelSyncFilters filters(User loginUser) {
        SeatunnelSyncFilters filters = new SeatunnelSyncFilters();
        Optional<SeatunnelSyncQuery> query = query(loginUser, new SeatunnelSyncQueryRequest());
        if (!query.isPresent()) {
            return filters;
        }
        Set<String> categories = new TreeSet<>();
        Map<String, SeatunnelSyncFilters.Instance> instances = new LinkedHashMap<>();
        Set<String> connKeys = new TreeSet<>();
        Map<Long, String> projects = new LinkedHashMap<>();
        for (SeatunnelSyncRelationRow row : relationDao.queryRelationList(query.get())) {
            projects.putIfAbsent(row.getProjectCode(), row.getProjectName());
            addFilter(categories, instances, connKeys, row.getSourceCategory(), row.getSourceAddress(),
                    row.getSourceConnKey());
            addFilter(categories, instances, connKeys, row.getSinkCategory(), row.getSinkAddress(),
                    row.getSinkConnKey());
        }
        filters.setCategories(new ArrayList<>(categories));
        filters.setInstances(instances.values().stream()
                .sorted(Comparator.comparing(SeatunnelSyncFilters.Instance::getCategory)
                        .thenComparing(SeatunnelSyncFilters.Instance::getAddress))
                .collect(Collectors.toList()));
        filters.setConnKeys(new ArrayList<>(connKeys));
        filters.setProjects(projects.entrySet().stream()
                .map(entry -> new SeatunnelSyncFilters.Project(entry.getKey(), entry.getValue()))
                .sorted(Comparator.comparing(project -> String.valueOf(project.getName())))
                .collect(Collectors.toList()));
        return filters;
    }

    @Override
    public String exportCsv(User loginUser, SeatunnelSyncQueryRequest request) {
        boolean chinese = Locale.SIMPLIFIED_CHINESE.getLanguage()
                .equals(LocaleContextHolder.getLocale().getLanguage());
        StringBuilder csv = new StringBuilder("﻿");
        csv.append(String.join(",", chinese
                ? new String[]{"项目", "工作流", "任务", "工作流状态", "源类型", "源插件", "源连接", "源实例", "源库", "源表/Topic",
                        "源匹配方式", "源规则", "目标类型", "目标插件", "目标连接", "目标实例", "目标库", "目标表/Topic", "目标规则", "结果状态",
                        "刷新时间"}
                : new String[]{"project", "workflow", "task", "workflow state", "source category", "source plugin",
                        "source connection", "source address", "source database", "source object", "source mode",
                        "source rule", "sink category", "sink plugin", "sink connection", "sink address",
                        "sink database", "sink object", "sink rule", "state", "refresh time"}))
                .append("\r\n");
        Optional<SeatunnelSyncQuery> query = query(loginUser, request);
        if (!query.isPresent()) {
            return csv.toString();
        }
        SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        List<SeatunnelSyncRelationRow> rows = relationDao.queryRelationList(query.get());
        for (SeatunnelSyncRelationRow row : rows.subList(0, Math.min(rows.size(), MAX_EXPORT_ROWS))) {
            String state = row.getStale() == null ? ""
                    : row.getStale() == SeatunnelSyncRelation.STALE
                            ? (chinese ? "沿用上次结果" : "kept from an earlier refresh")
                            : row.getStale() == SeatunnelSyncRelation.UNEXPANDED ? (chinese ? "正则未展开" : "not expanded")
                                    : outdated(row) ? (chinese ? "配置已变更，待刷新" : "config changed") : "";
            String release = row.getReleaseState() == null ? ""
                    : row.getReleaseState() == 1 ? (chinese ? "上线" : "online") : (chinese ? "下线" : "offline");
            String[] values = {row.getProjectName(), row.getWorkflowName(), row.getTaskName(), release,
                    row.getSourceCategory(), row.getSourcePlugin(), row.getSourceConnKey(), row.getSourceAddress(),
                    row.getSourceDatabaseName(), row.getSourceObjectName(), row.getSourceMode(), row.getSourceRule(),
                    row.getSinkCategory(), row.getSinkPlugin(), row.getSinkConnKey(), row.getSinkAddress(),
                    row.getSinkDatabaseName(), row.getSinkObjectName(), row.getSinkRule(), state,
                    row.getRefreshTime() == null ? "" : format.format(row.getRefreshTime())};
            csv.append(java.util.Arrays.stream(values).map(SeatunnelSyncServiceImpl::csvValue)
                    .collect(Collectors.joining(","))).append("\r\n");
        }
        return csv.toString();
    }

    @Override
    public String taskName(String script) {
        String name = SeatunnelTaskNamer.name(script);
        if (name == null || name.isEmpty()) {
            throw new ServiceException(Status.SEATUNNEL_TASK_NAME_FAILED);
        }
        return name;
    }

    @Override
    public SeatunnelSyncRefreshResult refresh(User loginUser, List<Long> taskCodes) {
        if (!refreshing.compareAndSet(false, true)) {
            throw new ServiceException(Status.SEATUNNEL_SYNC_REFRESHING);
        }
        try {
            return doRefresh(loginUser, taskCodes == null ? Collections.emptyList() : taskCodes);
        } finally {
            refreshing.set(false);
        }
    }

    private SeatunnelSyncRefreshResult doRefresh(User loginUser, List<Long> taskCodes) {
        long start = System.currentTimeMillis();
        List<Long> visible = isAdmin(loginUser) ? null : projectService.getAuthorizedProjectCodes(loginUser);
        Set<Long> requested = new HashSet<>(taskCodes);
        List<TaskDefinition> allTasks = taskDefinitionMapper.queryDefinitionsByTaskType(SEATUNNEL).stream()
                .filter(task -> visible == null || visible.contains(task.getProjectCode()))
                .collect(Collectors.toList());
        List<TaskDefinition> tasks = requested.isEmpty() ? allTasks
                : allTasks.stream().filter(task -> requested.contains(task.getCode())).collect(Collectors.toList());
        Map<Long, Long> workflows = workflowCodes(tasks);
        HostGuard hostGuard = new HostGuard(aiProperties.getHttpSample().getDeniedHosts(), false);
        List<SeatunnelConnection> connections = connectionService.allConnections();
        SeatunnelObjectExpander expander = new SeatunnelObjectExpander(connections, this::list, hostGuard);
        SeatunnelSyncRefreshResult result = new SeatunnelSyncRefreshResult();
        for (TaskDefinition task : tasks) {
            SeatunnelSyncTask state;
            try {
                state = refreshTask(loginUser, task, workflows.get(task.getCode()), expander, connections, result);
            } catch (Exception e) {
                log.warn("Failed to refresh the synchronization relations of the task {}", task.getCode(), e);
                state = SeatunnelSyncTask.builder().taskCode(task.getCode()).projectCode(task.getProjectCode())
                        .workflowCode(workflows.get(task.getCode())).taskVersion(task.getVersion())
                        .refreshStatus(SeatunnelSyncTask.FAILED).message(SeatunnelObjectExpander.message(e))
                        .refreshUser(loginUser.getId()).refreshTime(new Date()).build();
                syncTaskDao.save(state);
            }
            result.setTaskCount(result.getTaskCount() + 1);
            if (SeatunnelSyncTask.OK.equals(state.getRefreshStatus())) {
                result.setOkCount(result.getOkCount() + 1);
            } else if (SeatunnelSyncTask.PARTIAL.equals(state.getRefreshStatus())) {
                result.setPartialCount(result.getPartialCount() + 1);
            } else {
                result.setFailedCount(result.getFailedCount() + 1);
            }
            if (state.getMessage() != null && result.getProblems().size() < MAX_PROBLEMS) {
                result.getProblems().add(task.getName() + ": " + state.getMessage());
            }
        }
        if (requested.isEmpty()) {
            // The relations of the deleted tasks and of the tasks which are not SeaTunnel tasks any more
            Set<Long> existing = allTasks.stream().map(TaskDefinition::getCode).collect(Collectors.toSet());
            List<Long> removed = syncTaskDao.queryAll().stream()
                    .filter(task -> visible == null || visible.contains(task.getProjectCode()))
                    .map(SeatunnelSyncTask::getTaskCode).filter(code -> !existing.contains(code))
                    .collect(Collectors.toList());
            if (!removed.isEmpty()) {
                transactionTemplate.execute(status -> {
                    relationDao.deleteByTaskCodes(removed);
                    syncTaskDao.deleteByTaskCodes(removed);
                    return null;
                });
            }
        }
        result.setMillis(System.currentTimeMillis() - start);
        return result;
    }

    private SeatunnelSyncTask refreshTask(User loginUser, TaskDefinition task, Long workflowCode,
                                          SeatunnelObjectExpander expander, List<SeatunnelConnection> connections,
                                          SeatunnelSyncRefreshResult result) {
        SeatunnelSyncTask state = SeatunnelSyncTask.builder().taskCode(task.getCode())
                .projectCode(task.getProjectCode()).workflowCode(workflowCode).taskVersion(task.getVersion())
                .refreshStatus(SeatunnelSyncTask.OK).refreshUser(loginUser.getId()).refreshTime(new Date())
                .build();
        List<String> problems = new ArrayList<>();
        ParsedJob job;
        try {
            job = SeatunnelLineageParser.parse(config(task));
        } catch (IllegalStateException e) {
            job = ParsedJob.failed(e.getMessage());
        }
        List<SeatunnelSyncRelation> entities = new ArrayList<>();
        if (job.error() != null) {
            state.setRefreshStatus(SeatunnelSyncTask.FAILED);
            problems.add(job.error());
        } else {
            List<SeatunnelSyncRelation> previous = relationDao.queryByTaskCode(task.getCode());
            List<List<ResolvedObject>> resolved = new ArrayList<>();
            for (PluginEnd source : job.sources()) {
                List<ResolvedObject> objects = new ArrayList<>();
                for (DeclaredObject declared : source.objects()) {
                    if (declared.mode() != LineageMode.REGEX) {
                        objects.add(ResolvedObject.of(declared));
                        continue;
                    }
                    SeatunnelObjectExpander.Expansion expansion = expander.expand(source, declared);
                    if (expansion.error == null) {
                        for (TableId table : expansion.tables) {
                            objects.add(new ResolvedObject(table, declared.rule(), LineageMode.REGEX, true, false));
                        }
                        if (expansion.tables.isEmpty()) {
                            objects.add(new ResolvedObject(null, declared.rule(), LineageMode.REGEX, true, false));
                            problems.add(declared.rule() + ": no object matches");
                        }
                        continue;
                    }
                    state.setRefreshStatus(SeatunnelSyncTask.PARTIAL);
                    problems.add(declared.rule() + ": " + expansion.error);
                    List<ResolvedObject> kept = kept(previous, source, declared.rule());
                    objects.addAll(kept.isEmpty()
                            ? Collections.singletonList(new ResolvedObject(null, declared.rule(), LineageMode.REGEX,
                                    true, false))
                            : kept);
                }
                resolved.add(objects);
            }
            Map<String, String> connKeys = connKeys(job, expander);
            Set<String> seen = new HashSet<>();
            for (Relation relation : SeatunnelLineage.relations(job, resolved)) {
                SeatunnelSyncRelation entity = toEntity(task, workflowCode, relation, connKeys, state);
                if (seen.add(identity(entity)) && entities.size() < MAX_RELATIONS_PER_TASK) {
                    entities.add(entity);
                }
            }
            if (entities.size() >= MAX_RELATIONS_PER_TASK) {
                problems.add("only the first " + MAX_RELATIONS_PER_TASK + " relations are kept");
            }
        }
        String message = problems.isEmpty() ? null : String.join("; ", problems);
        state.setMessage(message == null || message.length() <= MAX_MESSAGE_LENGTH ? message
                : message.substring(0, MAX_MESSAGE_LENGTH) + "...");
        transactionTemplate.execute(status -> {
            relationDao.replace(task.getCode(), entities);
            syncTaskDao.save(state);
            return null;
        });
        result.setRelationCount(result.getRelationCount() + entities.size());
        return state;
    }

    /**
     * The config of the task: the script, or the file of the resource center.
     */
    private String config(TaskDefinition task) {
        ObjectNode params = JSONUtils.parseObject(task.getTaskParams());
        if (params == null) {
            throw new IllegalStateException("the task parameters can not be read");
        }
        JsonNode useCustom = params.path("useCustom");
        if (useCustom.isMissingNode() || useCustom.isNull() || useCustom.asBoolean()) {
            return params.path("rawScript").asText("");
        }
        JsonNode resources = params.path("resourceList");
        String resource = resources.isArray() && resources.size() > 0
                ? resources.get(0).path("resourceName").asText("")
                : "";
        if (resource.isEmpty()) {
            throw new IllegalStateException("the task uses a config file of the resource center, but none is set");
        }
        StorageOperator storage = storageOperator.getIfAvailable();
        if (storage == null) {
            throw new IllegalStateException("the resource center is not configured, the config file " + resource
                    + " can not be read");
        }
        try {
            return String.join("\n", storage.fetchFileContent(resource, 0, MAX_CONFIG_LINES));
        } catch (Exception e) {
            throw new IllegalStateException("failed to read the config file " + resource + ": "
                    + SeatunnelObjectExpander.message(e), e);
        }
    }

    /**
     * The objects found by an earlier refresh for a regular expression which could not be expanded now.
     */
    private static List<ResolvedObject> kept(List<SeatunnelSyncRelation> previous, PluginEnd source, String rule) {
        Map<String, ResolvedObject> kept = new LinkedHashMap<>();
        boolean withSchema = "POSTGRESQL".equals(source.category()) || "SQLSERVER".equals(source.category());
        for (SeatunnelSyncRelation relation : previous) {
            if (!rule.equals(relation.getSourceRule()) || !Objects.equals(source.address(), relation.getSourceAddress())
                    || Objects.equals(relation.getStale(), SeatunnelSyncRelation.UNEXPANDED)) {
                continue;
            }
            String object = relation.getSourceObjectName();
            TableId table = withSchema && object.contains(".")
                    ? new TableId(relation.getSourceDatabaseName(), object.substring(0, object.indexOf('.')),
                            object.substring(object.indexOf('.') + 1))
                    : new TableId(relation.getSourceDatabaseName(), null, object);
            kept.putIfAbsent(table.path(), new ResolvedObject(table, rule, LineageMode.REGEX, true, true));
        }
        return new ArrayList<>(kept.values());
    }

    /**
     * The registered connection of each plugin, by category, plugin and address.
     */
    private static Map<String, String> connKeys(ParsedJob job, SeatunnelObjectExpander expander) {
        Map<String, String> keys = new HashMap<>();
        List<PluginEnd> ends = new ArrayList<>(job.sources());
        ends.addAll(job.sinks());
        for (PluginEnd end : ends) {
            expander.registeredOf(end).ifPresent(connection -> keys.putIfAbsent(
                    end.category() + "|" + end.plugin() + "|" + end.address(), connection.key()));
        }
        return keys;
    }

    private static SeatunnelSyncRelation toEntity(TaskDefinition task, Long workflowCode, Relation relation,
                                                  Map<String, String> connKeys, SeatunnelSyncTask state) {
        LineageSide source = relation.source();
        LineageSide sink = relation.sink();
        return SeatunnelSyncRelation.builder().taskCode(task.getCode()).projectCode(task.getProjectCode())
                .workflowCode(workflowCode)
                .sourceCategory(source.category()).sourcePlugin(source.plugin())
                .sourceConnKey(connKeys.get(source.category() + "|" + source.plugin() + "|" + source.address()))
                .sourceAddress(cut(source.address(), 1024)).sourceDatabaseName(cut(source.database(), 255))
                .sourceObjectName(cut(source.object(), 1024)).sourceRule(cut(source.rule(), 1024))
                .sourceMode(source.mode().name())
                .sinkCategory(sink.category()).sinkPlugin(sink.plugin())
                .sinkConnKey(connKeys.get(sink.category() + "|" + sink.plugin() + "|" + sink.address()))
                .sinkAddress(cut(sink.address(), 1024)).sinkDatabaseName(cut(sink.database(), 255))
                .sinkObjectName(cut(sink.object(), 1024)).sinkRule(cut(sink.rule(), 1024))
                .sinkMode(sink.mode().name())
                .stale(relation.unexpanded() ? SeatunnelSyncRelation.UNEXPANDED
                        : relation.stale() ? SeatunnelSyncRelation.STALE : SeatunnelSyncRelation.FRESH)
                .createTime(state.getRefreshTime()).build();
    }

    private static String identity(SeatunnelSyncRelation relation) {
        return String.join("|", relation.getSourceCategory(), String.valueOf(relation.getSourceAddress()),
                String.valueOf(relation.getSourceDatabaseName()), String.valueOf(relation.getSourceObjectName()),
                String.valueOf(relation.getSourceRule()), relation.getSinkCategory(),
                String.valueOf(relation.getSinkAddress()), String.valueOf(relation.getSinkDatabaseName()),
                String.valueOf(relation.getSinkObjectName()));
    }

    private Map<Long, Long> workflowCodes(List<TaskDefinition> tasks) {
        Map<Long, Long> workflows = new HashMap<>();
        if (tasks.isEmpty()) {
            return workflows;
        }
        Long[] codes = tasks.stream().map(TaskDefinition::getCode).toArray(Long[]::new);
        for (WorkflowTaskRelation relation : workflowTaskRelationMapper.queryByTaskCodes(codes)) {
            workflows.putIfAbsent(relation.getPostTaskCode(), relation.getWorkflowDefinitionCode());
        }
        return workflows;
    }

    private List<org.apache.dolphinscheduler.ai.connection.BrowseNode> list(SeatunnelConnection connection,
                                                                            String parent) throws Exception {
        ConnectionBrowser browser = browsers.stream().filter(item -> item.supports(connection.type())).findFirst()
                .orElseThrow(() -> new IllegalStateException(connection.type().label() + " can not be listed"));
        return browser.list(connection, parent);
    }

    /**
     * @return the query of the visible projects, empty when the user sees no project
     */
    private Optional<SeatunnelSyncQuery> query(User loginUser, SeatunnelSyncQueryRequest request) {
        List<Long> visible = null;
        if (!isAdmin(loginUser)) {
            visible = projectService.getAuthorizedProjectCodes(loginUser);
            if (visible.isEmpty()) {
                return Optional.empty();
            }
        }
        String direction = request.getDirection() == null ? null : request.getDirection().toUpperCase(Locale.ROOT);
        String keyword = request.getKeyword() == null ? "" : request.getKeyword().trim();
        return Optional.of(SeatunnelSyncQuery.builder().projectCodes(visible)
                .direction(SeatunnelSyncQuery.SOURCE.equals(direction) || SeatunnelSyncQuery.SINK.equals(direction)
                        ? direction
                        : null)
                .categories(request.getCategories() == null || request.getCategories().isEmpty() ? null
                        : request.getCategories())
                .address(blankToNull(request.getAddress())).connKey(blankToNull(request.getConnKey()))
                .keywordPattern(keyword.isEmpty() ? null
                        : "%" + keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%")
                .projectCode(request.getProjectCode()).releaseState(request.getReleaseState())
                .mode(blankToNull(request.getMode())).stale(request.getStale()).build());
    }

    /**
     * Merge the relations of a task expanded from the same regular expression to the same sink.
     */
    private static List<SeatunnelSyncRelationVO> fold(List<SeatunnelSyncRelationRow> rows) {
        Map<String, SeatunnelSyncRelationVO> folded = new LinkedHashMap<>();
        for (SeatunnelSyncRelationRow row : rows) {
            boolean regex = LineageMode.REGEX.name().equals(row.getSourceMode());
            String key = regex
                    ? row.getTaskCode() + "|" + row.getSourceAddress() + "|" + row.getSourceRule() + "|"
                            + row.getSinkAddress() + "|" + row.getSinkRule()
                    : "row|" + row.getId();
            SeatunnelSyncRelationVO vo = folded.get(key);
            if (vo == null) {
                folded.put(key, toVO(row));
            } else {
                vo.setFoldedCount(vo.getFoldedCount() + 1);
                vo.setSourceDatabaseName(Objects.equals(vo.getSourceDatabaseName(), row.getSourceDatabaseName())
                        ? vo.getSourceDatabaseName()
                        : null);
                vo.setSinkDatabaseName(Objects.equals(vo.getSinkDatabaseName(), row.getSinkDatabaseName())
                        ? vo.getSinkDatabaseName()
                        : null);
                vo.setSourceObjectName(vo.getSourceRule());
                // The template of the sink, e.g. ${table_name} of table = ${table_name}
                vo.setSinkObjectName(vo.getSinkRule() == null ? null
                        : vo.getSinkRule().replaceFirst("^[\\w.-]+ = ", ""));
                if (row.getStale() != null && row.getStale() == SeatunnelSyncRelation.STALE) {
                    vo.setStale(SeatunnelSyncRelation.STALE);
                }
            }
        }
        return new ArrayList<>(folded.values());
    }

    private void addRuns(List<SeatunnelSyncRelationVO> rows) {
        Set<Long> taskCodes = rows.stream().map(SeatunnelSyncRelationRow::getTaskCode)
                .collect(Collectors.toCollection(LinkedHashSet::new));
        if (taskCodes.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        Map<Long, long[]> counts = new HashMap<>();
        countRuns(counts, relationDao.countRunsByState(taskCodes, new Date(now - TimeUnit.DAYS.toMillis(7))), 0);
        countRuns(counts, relationDao.countRunsByState(taskCodes, new Date(now - TimeUnit.DAYS.toMillis(30))), 2);
        Map<Long, SeatunnelTaskRunStat> last = new HashMap<>();
        for (SeatunnelTaskRunStat run : relationDao.queryLastRuns(taskCodes)) {
            last.put(run.getTaskCode(), run);
        }
        for (SeatunnelSyncRelationVO row : rows) {
            long[] count = counts.getOrDefault(row.getTaskCode(), new long[4]);
            row.setSuccess7d(count[0]);
            row.setFailure7d(count[1]);
            row.setSuccess30d(count[2]);
            row.setFailure30d(count[3]);
            SeatunnelTaskRunStat run = last.get(row.getTaskCode());
            if (run != null) {
                row.setLastRunState(state(run.getState()));
                row.setLastRunStartTime(run.getStartTime());
                row.setLastRunEndTime(run.getEndTime());
            }
        }
    }

    private static void countRuns(Map<Long, long[]> counts, List<SeatunnelTaskRunStat> stats, int offset) {
        for (SeatunnelTaskRunStat stat : stats) {
            long[] count = counts.computeIfAbsent(stat.getTaskCode(), code -> new long[4]);
            TaskExecutionStatus state;
            try {
                state = TaskExecutionStatus.of(stat.getState());
            } catch (IllegalArgumentException e) {
                continue;
            }
            if (state.isSuccess() || state.isForceSuccess()) {
                count[offset] += stat.getRunCount();
            } else if (state.isFailure()) {
                count[offset + 1] += stat.getRunCount();
            }
        }
    }

    private static String state(int code) {
        try {
            return TaskExecutionStatus.of(code).name();
        } catch (IllegalArgumentException e) {
            return String.valueOf(code);
        }
    }

    private static SeatunnelSyncRelationVO toVO(SeatunnelSyncRelationRow row) {
        SeatunnelSyncRelationVO vo = JSONUtils.parseObject(JSONUtils.toJsonString(row), SeatunnelSyncRelationVO.class);
        vo.setConfigChanged(outdated(row));
        return vo;
    }

    private static boolean outdated(SeatunnelSyncRelationRow row) {
        return row.getRefreshTaskVersion() != null && !row.getRefreshTaskVersion().equals(row.getTaskVersion());
    }

    private static void addFilter(Set<String> categories, Map<String, SeatunnelSyncFilters.Instance> instances,
                                  Set<String> connKeys, String category, String address, String connKey) {
        if (category == null || "OTHER".equals(category)) {
            return;
        }
        categories.add(category);
        if (address != null && !address.isEmpty()) {
            instances.putIfAbsent(category + "|" + address,
                    new SeatunnelSyncFilters.Instance(category, address, connKey));
        }
        if (connKey != null) {
            connKeys.add(connKey);
        }
    }

    private static void addObject(Map<String, SeatunnelSyncSummary.ObjectStat> objects,
                                  Map<String, Set<Long>> objectTasks, String category, String address,
                                  String database, String object, long taskCode) {
        String key = objectKey(category, address, database, object);
        objects.computeIfAbsent(key, k -> {
            SeatunnelSyncSummary.ObjectStat stat = new SeatunnelSyncSummary.ObjectStat();
            stat.setCategory(category);
            stat.setAddress(address);
            stat.setDatabase(database);
            stat.setObject(object);
            return stat;
        });
        objectTasks.computeIfAbsent(key, k -> new HashSet<>()).add(taskCode);
    }

    private static String objectKey(String category, String address, String database, String object) {
        return category + "|" + address + "|" + database + "|" + object;
    }

    private static String csvValue(String value) {
        if (value == null) {
            return "";
        }
        // A leading formula character is neutralized for the spreadsheets
        String text = value.matches("^[=+\\-@].*") ? "'" + value : value;
        return text.matches(".*[,\"\\r\\n].*") || text.contains("\n")
                ? "\"" + text.replace("\"", "\"\"") + "\""
                : text;
    }

    private static String cut(String value, int length) {
        return value == null || value.length() <= length ? value : value.substring(0, length);
    }

    private static String blankToNull(String value) {
        return value == null || value.trim().isEmpty() ? null : value.trim();
    }
}
