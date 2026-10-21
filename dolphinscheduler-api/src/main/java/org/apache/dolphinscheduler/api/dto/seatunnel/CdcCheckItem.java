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

package org.apache.dolphinscheduler.api.dto.seatunnel;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * A prerequisite of change data capture on the database of a connection, e.g. the binlog format of MySQL.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class CdcCheckItem {

    public static final String OK = "ok";
    public static final String WARNING = "warning";
    public static final String ERROR = "error";

    /**
     * log_bin, binlog_format, binlog_row_image, replication_grant, time_zone, wal_level, replication_role,
     * replication_slots or publication
     */
    private String item;

    /**
     * ok, warning (the job may run with surprises) or error (the job fails)
     */
    private String level;

    /**
     * The value found, e.g. STATEMENT
     */
    private String value;

    /**
     * What to run or change, e.g. a GRANT statement, empty when ok
     */
    private String hint;
}
