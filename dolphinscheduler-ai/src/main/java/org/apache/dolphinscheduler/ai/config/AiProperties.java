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

package org.apache.dolphinscheduler.ai.config;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration of the AI assistant, prefix {@code ai}.
 */
@ConfigurationProperties(prefix = "ai")
public class AiProperties {

    /**
     * Whether the AI assistant is enabled.
     */
    private boolean enabled = false;

    /**
     * Max requests per user per minute.
     */
    private int rateLimitPerUserPerMinute = 10;

    private final Llm llm = new Llm();

    private final Seatunnel seatunnel = new Seatunnel();

    private final HttpSample httpSample = new HttpSample();

    private final Connection connection = new Connection();

    private final Sensitive sensitive = new Sensitive();

    private final Tuning tuning = new Tuning();

    private final Chat chat = new Chat();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getRateLimitPerUserPerMinute() {
        return rateLimitPerUserPerMinute;
    }

    public void setRateLimitPerUserPerMinute(int rateLimitPerUserPerMinute) {
        this.rateLimitPerUserPerMinute = rateLimitPerUserPerMinute;
    }

    public Llm getLlm() {
        return llm;
    }

    public Seatunnel getSeatunnel() {
        return seatunnel;
    }

    public HttpSample getHttpSample() {
        return httpSample;
    }

    public Connection getConnection() {
        return connection;
    }

    public Sensitive getSensitive() {
        return sensitive;
    }

    public Chat getChat() {
        return chat;
    }

    public Tuning getTuning() {
        return tuning;
    }

    /**
     * AWS Bedrock settings.
     */
    public static class Llm {

        private String region = "us-east-1";

        /**
         * Model or inference profile id used to generate configs.
         */
        private String model = "us.anthropic.claude-sonnet-5-5";

        /**
         * Cheaper model used for auxiliary work such as summarizing long conversations.
         */
        private String fastModel = "us.anthropic.claude-haiku-5-5";

        /**
         * Optional static credentials, the AWS default credentials provider chain (instance role, environment
         * variables such as AWS_BEARER_TOKEN_BEDROCK, profile) is used when empty.
         */
        private String accessKeyId = "";

        private String secretAccessKey = "";

        /**
         * How long the model may send nothing, a long reply that keeps coming is not cut
         */
        private Duration timeout = Duration.ofSeconds(120);

        /**
         * How long a model call may take while the model sends something
         */
        private Duration maxCallDuration = Duration.ofMinutes(15);

        /**
         * A reply cut by this limit is continued, up to 3 times
         */
        private int maxTokens = 16384;

        public String getRegion() {
            return region;
        }

        public void setRegion(String region) {
            this.region = region;
        }

        public String getModel() {
            return model;
        }

        public void setModel(String model) {
            this.model = model;
        }

        public String getFastModel() {
            return fastModel;
        }

        public void setFastModel(String fastModel) {
            this.fastModel = fastModel;
        }

        public String getAccessKeyId() {
            return accessKeyId;
        }

        public void setAccessKeyId(String accessKeyId) {
            this.accessKeyId = accessKeyId;
        }

        public String getSecretAccessKey() {
            return secretAccessKey;
        }

        public void setSecretAccessKey(String secretAccessKey) {
            this.secretAccessKey = secretAccessKey;
        }

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public int getMaxTokens() {
            return maxTokens;
        }

        public Duration getMaxCallDuration() {
            return maxCallDuration;
        }

        public void setMaxCallDuration(Duration maxCallDuration) {
            this.maxCallDuration = maxCallDuration;
        }

        public void setMaxTokens(int maxTokens) {
            this.maxTokens = maxTokens;
        }
    }

    /**
     * SeaTunnel settings.
     */
    public static class Seatunnel {

        /**
         * SeaTunnel version the generated configs target, should match the connector metadata.
         */
        private String version = "2.3.13";

        /**
         * SeaTunnel installation directory, enables the engine level validation when set.
         */
        private String home = "";

        /**
         * Connector metadata json file, the built-in metadata is used when empty.
         */
        private String metadataPath = "";

        private Duration checkTimeout = Duration.ofSeconds(60);

        /**
         * Max rounds of automatic fixing when the generated config fails the validation.
         */
        private int maxFixAttempts = 3;

        /**
         * The time zone of the MySQL servers for the temporal values read by MySQL-CDC (server-time-zone).
         */
        private String cdcServerTimeZone = "Asia/Shanghai";

        /**
         * The REST addresses of the SeaTunnel cluster separated by commas, e.g. http://node01:8080, for the
         * SeaTunnel page of the monitor; empty: the nodes of config/hazelcast-client.yaml of the home and the http
         * port of its seatunnel.yaml.
         */
        private String restUrls = "";

        public String getRestUrls() {
            return restUrls;
        }

        public void setRestUrls(String restUrls) {
            this.restUrls = restUrls;
        }

        public String getCdcServerTimeZone() {
            return cdcServerTimeZone;
        }

        public void setCdcServerTimeZone(String cdcServerTimeZone) {
            this.cdcServerTimeZone = cdcServerTimeZone;
        }

        public String getVersion() {
            return version;
        }

        public void setVersion(String version) {
            this.version = version;
        }

        public String getHome() {
            return home;
        }

        public void setHome(String home) {
            this.home = home;
        }

        public String getMetadataPath() {
            return metadataPath;
        }

        public void setMetadataPath(String metadataPath) {
            this.metadataPath = metadataPath;
        }

        public Duration getCheckTimeout() {
            return checkTimeout;
        }

        public void setCheckTimeout(Duration checkTimeout) {
            this.checkTimeout = checkTimeout;
        }

        public int getMaxFixAttempts() {
            return maxFixAttempts;
        }

        public void setMaxFixAttempts(int maxFixAttempts) {
            this.maxFixAttempts = maxFixAttempts;
        }
    }

    /**
     * Settings of the tool which calls the HTTP API given by the user to get the fields of the response.
     */
    public static class HttpSample {

        private boolean enabled = true;

        private Duration timeout = Duration.ofSeconds(10);

        /**
         * The response is truncated after this size.
         */
        private int maxResponseBytes = 1024 * 1024;

        private int maxCallsPerRequest = 3;

        /**
         * Hosts, IPs or CIDRs which are never called, in addition to the loopback, link-local (e.g. the cloud
         * metadata service), any-local and multicast addresses.
         */
        private List<String> deniedHosts = new ArrayList<>();

        /**
         * Only call the hosts the user wrote in the conversation or the script. By default any host which is not
         * denied can be called, and only the requests with a credential are restricted to the hosts of the user.
         */
        private boolean onlyUserHosts = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public int getMaxResponseBytes() {
            return maxResponseBytes;
        }

        public void setMaxResponseBytes(int maxResponseBytes) {
            this.maxResponseBytes = maxResponseBytes;
        }

        public int getMaxCallsPerRequest() {
            return maxCallsPerRequest;
        }

        public void setMaxCallsPerRequest(int maxCallsPerRequest) {
            this.maxCallsPerRequest = maxCallsPerRequest;
        }

        public List<String> getDeniedHosts() {
            return deniedHosts;
        }

        public void setDeniedHosts(List<String> deniedHosts) {
            this.deniedHosts = deniedHosts;
        }

        public boolean isOnlyUserHosts() {
            return onlyUserHosts;
        }

        public void setOnlyUserHosts(boolean onlyUserHosts) {
            this.onlyUserHosts = onlyUserHosts;
        }
    }

    /**
     * Settings of the SeaTunnel connections maintained in the security center.
     */
    public static class Connection {

        /**
         * Timeout to connect, list the objects and sample the data of a connection.
         */
        private Duration timeout = Duration.ofSeconds(10);

        /**
         * The jar of the Databricks JDBC driver (e.g. databricks-jdbc-3.4.3.jar), loaded in its own class loader to
         * test and browse the Databricks connections. Empty to look for the driver in the libs of the api-server.
         */
        private String databricksDriver = "";

        public Duration getTimeout() {
            return timeout;
        }

        public void setTimeout(Duration timeout) {
            this.timeout = timeout;
        }

        public String getDatabricksDriver() {
            return databricksDriver;
        }

        public void setDatabricksDriver(String databricksDriver) {
            this.databricksDriver = databricksDriver;
        }
    }

    /**
     * Personal data in the sampled messages and responses: the LLM only gets the format, the user sees it masked.
     */
    public static class Sensitive {

        /**
         * Field name keywords in addition to the built-in ones (phone, email, id_card, name, age, address, ...).
         */
        private List<String> fieldKeywords = new ArrayList<>();

        public List<String> getFieldKeywords() {
            return fieldKeywords;
        }

        public void setFieldKeywords(List<String> fieldKeywords) {
            this.fieldKeywords = fieldKeywords;
        }
    }

    /**
     * The tuning step of the SeaTunnel assistant: the options of the generated config which matter for the
     * performance and the reliability of the job, e.g. the upsert by primary key, the parallelism.
     */
    public static class Tuning {

        private boolean enabled = true;

        /**
         * The parallelism given to the large tables and the topics with many partitions, after the size of the
         * SeaTunnel cluster.
         */
        private int maxParallelism = 8;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxParallelism() {
            return maxParallelism;
        }

        public void setMaxParallelism(int maxParallelism) {
            this.maxParallelism = maxParallelism;
        }
    }

    /**
     * The chat requests of the assistant: a request goes on when the connection of the browser drops, the browser
     * gets the rest of it when it reconnects
     */
    public static class Chat {

        /**
         * The requests that run at the same time on an api server, the others wait
         */
        private int coreThreads = 4;

        private int maxThreads = 16;

        private int queueCapacity = 32;

        /**
         * How long a request may last
         */
        private Duration requestTimeout = Duration.ofMinutes(30);

        /**
         * A request without any connected browser for this long is cancelled, e.g. the page was closed
         */
        private Duration orphanTimeout = Duration.ofMinutes(2);

        /**
         * How long a finished request is kept for a browser that reconnects
         */
        private Duration keepFinished = Duration.ofMinutes(10);

        /**
         * The interval of the keep-alive comments, under the idle timeout of the proxies
         */
        private Duration heartbeat = Duration.ofSeconds(15);

        public int getCoreThreads() {
            return coreThreads;
        }

        public void setCoreThreads(int coreThreads) {
            this.coreThreads = coreThreads;
        }

        public int getMaxThreads() {
            return maxThreads;
        }

        public void setMaxThreads(int maxThreads) {
            this.maxThreads = maxThreads;
        }

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }

        public Duration getRequestTimeout() {
            return requestTimeout;
        }

        public void setRequestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
        }

        public Duration getOrphanTimeout() {
            return orphanTimeout;
        }

        public void setOrphanTimeout(Duration orphanTimeout) {
            this.orphanTimeout = orphanTimeout;
        }

        public Duration getKeepFinished() {
            return keepFinished;
        }

        public void setKeepFinished(Duration keepFinished) {
            this.keepFinished = keepFinished;
        }

        public Duration getHeartbeat() {
            return heartbeat;
        }

        public void setHeartbeat(Duration heartbeat) {
            this.heartbeat = heartbeat;
        }
    }
}
