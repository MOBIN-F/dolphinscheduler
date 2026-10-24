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

import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.api.utils.ShellUtils;

import org.apache.commons.lang3.StringUtils;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Runs shell commands in the environment of a SeaTunnel task: the env sources of the worker and the environment
 * config of the task, e.g. {@code export SEATUNNEL_HOME=...}. The output is returned, not written to the task log.
 */
public final class SeatunnelEnvironment {

    private static final String VARIABLE_PREFIX = "__DS_SEATUNNEL_ENV__";

    private SeatunnelEnvironment() {
    }

    /**
     * @return the values of the variables in the environment of the task, an absent variable is not in the map
     */
    public static Map<String, String> variables(TaskExecutionContext taskRequest, String... names) {
        StringBuilder command = new StringBuilder();
        for (String name : names) {
            command.append("[ -n \"${").append(name).append("+x}\" ] && printf '").append(VARIABLE_PREFIX)
                    .append(name).append("=%s\\n' \"$").append(name).append("\"\n");
        }
        Output output = run(taskRequest, command.toString(), false, 30);
        Map<String, String> values = new HashMap<>();
        if (output.exitCode < 0) {
            return values;
        }
        for (String line : output.text.split("\n")) {
            if (line.startsWith(VARIABLE_PREFIX)) {
                String assignment = line.substring(VARIABLE_PREFIX.length());
                int equals = assignment.indexOf('=');
                if (equals > 0) {
                    values.put(assignment.substring(0, equals), assignment.substring(equals + 1));
                }
            }
        }
        return values;
    }

    /**
     * @param login          whether bash is a login shell: the profile of the user is loaded, like the shell of a
     *                       task
     * @param timeoutSeconds the process is killed after it
     * @return the output, the exit code is -1 when the command could not be run or timed out
     */
    public static Output run(TaskExecutionContext taskRequest, String command, boolean login, long timeoutSeconds) {
        List<String> script = new ArrayList<>();
        ShellUtils.ENV_SOURCE_LIST.forEach(env -> script.add("source " + env));
        if (StringUtils.isNotBlank(taskRequest.getEnvironmentConfig())) {
            script.add(taskRequest.getEnvironmentConfig());
        }
        script.add(command);
        List<String> bash = new ArrayList<>();
        bash.add("bash");
        if (login) {
            bash.add("-l");
        }
        bash.add("-c");
        bash.add(String.join("\n", script));
        ProcessBuilder builder = new ProcessBuilder(bash).redirectErrorStream(true);
        if (taskRequest.getExecutePath() != null && new File(taskRequest.getExecutePath()).isDirectory()) {
            builder.directory(new File(taskRequest.getExecutePath()));
        }
        Process process = null;
        try {
            process = builder.start();
            process.getOutputStream().close();
            StringBuilder text = new StringBuilder();
            Thread reader = readAsync(process.getInputStream(), text);
            if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
                return new Output(-1, "timed out after " + timeoutSeconds + "s");
            }
            reader.join(TimeUnit.SECONDS.toMillis(5));
            synchronized (text) {
                return new Output(process.exitValue(), text.toString());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new Output(-1, "interrupted");
        } catch (IOException e) {
            return new Output(-1, e.getMessage());
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }

    private static Thread readAsync(InputStream in, StringBuilder text) {
        Thread thread = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    synchronized (text) {
                        text.append(line).append('\n');
                    }
                }
            } catch (IOException ignored) {
                // the process is gone
            }
        }, "SeatunnelEnvironment-output");
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    public static final class Output {

        private final int exitCode;
        private final String text;

        public Output(int exitCode, String text) {
            this.exitCode = exitCode;
            this.text = text == null ? "" : text;
        }

        public int getExitCode() {
            return exitCode;
        }

        public String getText() {
            return text;
        }
    }
}
