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

package org.apache.dolphinscheduler.plugin.task.seatunnel;

import static org.apache.dolphinscheduler.plugin.task.api.TaskConstants.EXIT_CODE_FAILURE;
import static org.apache.dolphinscheduler.plugin.task.seatunnel.Constants.CONFIG_OPTIONS;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.AbstractRemoteTask;
import org.apache.dolphinscheduler.plugin.task.api.ShellCommandExecutor;
import org.apache.dolphinscheduler.plugin.task.api.TaskCallBack;
import org.apache.dolphinscheduler.plugin.task.api.TaskConstants;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.api.enums.Direct;
import org.apache.dolphinscheduler.plugin.task.api.model.ApplicationInfo;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;
import org.apache.dolphinscheduler.plugin.task.api.model.TaskResponse;
import org.apache.dolphinscheduler.plugin.task.api.parameters.AbstractParameters;
import org.apache.dolphinscheduler.plugin.task.api.resource.ResourceContext;
import org.apache.dolphinscheduler.plugin.task.api.shell.IShellInterceptorBuilder;
import org.apache.dolphinscheduler.plugin.task.api.shell.ShellInterceptorBuilderFactory;
import org.apache.dolphinscheduler.plugin.task.api.utils.GlobalParameterUtils;
import org.apache.dolphinscheduler.plugin.task.api.utils.ParameterUtils;

import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.BooleanUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import lombok.extern.slf4j.Slf4j;

@Slf4j
public class SeatunnelTask extends AbstractRemoteTask {

    protected static final String SEATUNNEL_BIN_DIR = "${SEATUNNEL_HOME}/bin/";

    protected static final String ENV_SEATUNNEL_HOME = "SEATUNNEL_HOME";

    /**
     * The REST addresses of the cluster separated by commas, instead of the ones of the config of SEATUNNEL_HOME
     */
    protected static final String ENV_REST_URLS = "SEATUNNEL_REST_URLS";

    /**
     * How long a savepoint of the job may take before the stop of the task falls back to a cancel
     */
    protected static final String ENV_SAVEPOINT_TIMEOUT_MINUTES = "SEATUNNEL_SAVEPOINT_TIMEOUT_MINUTES";

    private static final String ENV_LOG_MAX_KB = "SEATUNNEL_TASK_LOG_MAX_KB";

    private static final String ENV_LOG_HEAD_KB = "SEATUNNEL_TASK_LOG_HEAD_KB";

    private static final String ENV_LOG_TAIL_KB = "SEATUNNEL_TASK_LOG_TAIL_KB";

    private static final long LOG_COMPACT_INTERVAL_MILLIS = TimeUnit.MINUTES.toMillis(5);

    private SeatunnelParameters seatunnelParameters;

    private final ShellCommandExecutor shellCommandExecutor;

    /**
     * The config of the job, set by {@link #buildOptions()}
     */
    protected String configContent;

    private Map<String, String> environment;

    private TaskCallBack taskCallBack;

    /**
     * Whether the client of the job runs
     */
    private volatile boolean clientRunning;

    public SeatunnelTask(TaskExecutionContext taskExecutionContext) {
        super(taskExecutionContext);

        this.shellCommandExecutor = new ShellCommandExecutor(taskExecutionContext);
    }

    @Override
    public List<String> getApplicationIds() throws TaskException {
        return Collections.emptyList();
    }

    @Override
    public void init() {
        log.info("Intialize SeaTunnel task params {}", JSONUtils.toPrettyJsonString(seatunnelParameters));
        if (seatunnelParameters == null || !seatunnelParameters.checkParameters()) {
            throw new TaskException("SeaTunnel task params is not valid");
        }
    }

    // todo split handle to submit and track
    @Override
    public void handle(TaskCallBack taskCallBack) throws TaskException {
        SeatunnelLogCompactor logCompactor = null;
        this.taskCallBack = taskCallBack;
        try {
            // construct process
            String command = buildCommand();
            logCompactor = startLogCompactor();
            beforeSubmit();
            IShellInterceptorBuilder<?, ?> shellActuatorBuilder = ShellInterceptorBuilderFactory.newBuilder()
                    .appendScript(command);

            clientRunning = true;
            TaskResponse commandExecuteResult;
            try {
                commandExecuteResult = shellCommandExecutor.run(shellActuatorBuilder, taskCallBack);
            } finally {
                clientRunning = false;
            }
            setExitStatusCode(afterClientExit(commandExecuteResult.getExitStatusCode()));
            setAppIds(String.join(TaskConstants.COMMA, getApplicationIds()));
            setProcessId(commandExecuteResult.getProcessId());
            seatunnelParameters.dealOutParam(shellCommandExecutor.getTaskOutputParams());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("The current SeaTunnel task has been interrupted", e);
            setExitStatusCode(EXIT_CODE_FAILURE);
            throw new TaskException("The current SeaTunnel task has been interrupted", e);
        } catch (Exception e) {
            log.error("SeaTunnel task error", e);
            setExitStatusCode(EXIT_CODE_FAILURE);
            throw new TaskException("Execute Seatunnel task failed", e);
        } finally {
            if (logCompactor != null) {
                logCompactor.close();
            }
        }
    }

    /**
     * Keeps the task log of a streaming job small: the job runs for days, its client writes its progress every minute
     */
    private SeatunnelLogCompactor startLogCompactor() {
        if (taskRequest.getLogPath() == null || !SeatunnelLogCompactor.isStreaming(configContent)) {
            return null;
        }
        Map<String, String> env = environment();
        SeatunnelLogCompactor compactor = SeatunnelLogCompactor.of(taskRequest.getLogPath(), configContent,
                env.get(ENV_LOG_MAX_KB), env.get(ENV_LOG_HEAD_KB), env.get(ENV_LOG_TAIL_KB));
        if (compactor != null) {
            compactor.start(LOG_COMPACT_INTERVAL_MILLIS);
        }
        return compactor;
    }

    /**
     * @return the SeaTunnel variables of the environment of the task, read once
     */
    protected Map<String, String> environment() {
        if (environment == null) {
            environment = SeatunnelEnvironment.variables(taskRequest, ENV_SEATUNNEL_HOME, ENV_REST_URLS,
                    ENV_LOG_MAX_KB, ENV_LOG_HEAD_KB, ENV_LOG_TAIL_KB, ENV_SAVEPOINT_TIMEOUT_MINUTES);
        }
        return environment;
    }

    /**
     * Tells master about the job of the cluster, saved as the app link of the task instance
     */
    protected void reportRuntimeContext(String runtimeContext) {
        if (taskCallBack == null || runtimeContext == null) {
            return;
        }
        try {
            taskCallBack.updateRemoteApplicationInfo(taskRequest.getTaskInstanceId(),
                    new ApplicationInfo(runtimeContext));
        } catch (Exception e) {
            log.warn("Report {} to master failed: {}", runtimeContext, e.getMessage());
        }
    }

    protected void setTaskCallBack(TaskCallBack taskCallBack) {
        this.taskCallBack = taskCallBack;
    }

    protected boolean isClientRunning() {
        return clientRunning;
    }

    /**
     * Called before the client of the job is started
     */
    protected void beforeSubmit() throws Exception {
    }

    /**
     * @param exitStatusCode the exit code of the client of the job
     * @return the exit code of the task
     */
    protected int afterClientExit(int exitStatusCode) throws Exception {
        return exitStatusCode;
    }

    @Override
    public void submitApplication() throws TaskException {

    }

    @Override
    public void trackApplicationStatus() throws TaskException {

    }

    @Override
    public void cancelApplication() throws TaskException {
        // cancel process
        // the app ids of a SeaTunnel task are not ids of YARN applications, the executor would kill them on YARN
        String appIds = taskRequest.getAppIds();
        taskRequest.setAppIds(null);
        try {
            shellCommandExecutor.cancelApplication();
        } catch (Exception e) {
            throw new TaskException("cancel application error", e);
        } finally {
            taskRequest.setAppIds(appIds);
        }
    }

    private String buildCommand() throws Exception {

        List<String> args = new ArrayList<>();
        args.add(SEATUNNEL_BIN_DIR + seatunnelParameters.getStartupScript());
        args.addAll(buildOptions());

        String command = String.join(" ", args);
        log.info("SeaTunnel task command: {}", command);

        return command;
    }

    protected List<String> buildOptions() throws Exception {
        List<String> args = new ArrayList<>();
        args.add(CONFIG_OPTIONS);
        String scriptContent;
        if (BooleanUtils.isTrue(seatunnelParameters.getUseCustom())) {
            scriptContent = buildCustomConfigContent();
        } else {
            String resourceFileName = seatunnelParameters.getResourceList().get(0).getResourceName();
            ResourceContext resourceContext = taskRequest.getResourceContext();
            scriptContent = FileUtils.readFileToString(
                    new File(resourceContext.getResourceItem(resourceFileName).getResourceAbsolutePathInLocal()),
                    StandardCharsets.UTF_8);
        }
        configContent = scriptContent;
        String filePath = buildConfigFilePath();
        createConfigFileIfNotExists(scriptContent, filePath);
        args.add(filePath);
        args.addAll(generateTaskParameters());
        return args;
    }

    private List<String> generateTaskParameters() {
        Map<String, String> variables = new HashMap<>();
        Map<String, Property> paramsMap = taskRequest.getPrepareParamsMap();
        List<Property> propertyList = GlobalParameterUtils.deserializeGlobalParameter(taskRequest.getGlobalParams());
        if (propertyList != null && !propertyList.isEmpty()) {
            for (Property property : propertyList) {
                variables.put(property.getProp(), paramsMap.get(property.getProp()).getValue());
            }
        }
        List<Property> localParams = this.seatunnelParameters.getLocalParams();
        if (localParams != null && !localParams.isEmpty()) {
            for (Property property : localParams) {
                if (property.getDirect().equals(Direct.IN)) {
                    variables.put(property.getProp(), paramsMap.get(property.getProp()).getValue());
                }
            }
        }
        List<String> parameters = new ArrayList<>();
        variables.forEach((k, v) -> {
            parameters.add("-i");
            parameters.add(String.format("%s=%s", k, quoteForBash(v)));
        });
        return parameters;
    }

    protected static String quoteForBash(String value) {
        if (value == null) {
            return "''";
        }
        // Escape single quotes in a bash-safe way: abc'def -> 'abc'"'"'def'
        return "'" + value.replace("'", "'\"'\"'") + "'";
    }

    private String buildCustomConfigContent() {
        log.info("raw custom config content : {}", seatunnelParameters.getRawScript());
        String script = seatunnelParameters.getRawScript().replaceAll("\\r\\n", System.lineSeparator());
        script = parseScript(script);
        return script;
    }

    private String buildConfigFilePath() {
        return String.format("%s/seatunnel_%s.%s", taskRequest.getExecutePath(),
                taskRequest.getTaskAppId(), formatDetector());
    }

    private String formatDetector() {
        return JSONUtils.checkJsonValid(seatunnelParameters.getRawScript(), false) ? Constants.JSON_SUFFIX
                : Constants.CONF_SUFFIX;
    }

    private void createConfigFileIfNotExists(String script, String scriptFile) throws IOException {
        log.info("tenantCode :{}, task dir:{}", taskRequest.getTenantCode(),
                taskRequest.getExecutePath());

        if (!Files.exists(Paths.get(scriptFile))) {
            log.info("generate script file:{}", scriptFile);

            // write data to file
            FileUtils.writeStringToFile(new File(scriptFile), script, StandardCharsets.UTF_8);
        }
    }

    @Override
    public AbstractParameters getParameters() {
        return seatunnelParameters;
    }

    private String parseScript(String script) {
        Map<String, Property> paramsMap = taskRequest.getPrepareParamsMap();
        return ParameterUtils.convertParameterPlaceholders(script, ParameterUtils.convert(paramsMap));
    }

    public void setSeatunnelParameters(SeatunnelParameters seatunnelParameters) {
        this.seatunnelParameters = seatunnelParameters;
    }
}
