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

package org.apache.dolphinscheduler.ai.connection;

import java.util.Locale;

/**
 * A MySQL or PostgreSQL source read by change data capture.
 */
public final class CdcSource {

    /**
     * The size of the server-id range of a MySQL job: the readers of the job have one id each.
     */
    public static final int SERVER_ID_RANGE = 16;

    public enum Mode {
        /** The existing rows, then the changes */
        INITIAL,
        /** The changes from now on */
        INCREMENTAL,
        /**
         * The existing rows only: read with Jdbc, a CDC source of SeaTunnel 2.3.13 does not end after the snapshot
         * when no change comes (stop.mode = latest waits for a binlog event)
         */
        SNAPSHOT
    }

    private final Mode mode;
    private final Long taskCode;
    private final String serverTimeZone;
    private final boolean schemaChanges;

    public CdcSource(Mode mode, Long taskCode, String serverTimeZone) {
        this(mode, taskCode, serverTimeZone, false);
    }

    /**
     * @param mode           what is synchronized
     * @param taskCode       the task of the job, its replication identity (server-id, slot name) is derived from it;
     *                       null when the task is not saved yet
     * @param serverTimeZone the time zone of the MySQL server for the temporal values of the binlog
     * @param schemaChanges  whether the DDL of the source tables (add, modify, drop or rename a column) is applied
     *                       to the sink tables too: MySQL-CDC only, the job has no transform
     */
    public CdcSource(Mode mode, Long taskCode, String serverTimeZone, boolean schemaChanges) {
        this.mode = mode;
        this.taskCode = taskCode;
        this.serverTimeZone = serverTimeZone;
        this.schemaChanges = schemaChanges;
    }

    public Mode mode() {
        return mode;
    }

    public Long taskCode() {
        return taskCode;
    }

    public String serverTimeZone() {
        return serverTimeZone;
    }

    public boolean schemaChanges() {
        return schemaChanges;
    }

    /**
     * @return the mode of a request, null for a Jdbc read
     */
    public static Mode modeOf(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Mode.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * @return whether the job reads the changes with a CDC connector, the snapshot only is a Jdbc read
     */
    public boolean capturesChanges() {
        return mode != Mode.SNAPSHOT;
    }

    /**
     * @return the server-id range of a MySQL job, unique for the task, null without the task
     */
    public String serverIdRange() {
        if (taskCode == null || taskCode <= 0) {
            return null;
        }
        long start = 100_000L + (taskCode % 1_000_000L) * SERVER_ID_RANGE;
        return start + "-" + (start + SERVER_ID_RANGE - 1);
    }

    /**
     * @return the replication slot of a PostgreSQL job, unique for the task, null without the task
     */
    public String slotName() {
        return taskCode == null || taskCode <= 0 ? null : "ds_seatunnel_" + taskCode;
    }

    /**
     * @return the startup.mode of the CDC source
     */
    public String startupMode() {
        return mode == Mode.INCREMENTAL ? "latest" : "initial";
    }
}
