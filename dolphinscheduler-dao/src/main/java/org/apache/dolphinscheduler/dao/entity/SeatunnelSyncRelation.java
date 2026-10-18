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

package org.apache.dolphinscheduler.dao.entity;

import java.util.Date;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

/**
 * A source object (table, topic, path) written to a sink object by a SeaTunnel task, as found by the last refresh.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("t_ds_seatunnel_sync_relation")
public class SeatunnelSyncRelation {

    public static final int FRESH = 0;
    /**
     * The regular expression could not be expanded by the refresh, the object comes from an earlier one.
     */
    public static final int STALE = 1;
    /**
     * The regular expression was never expanded, the object is the rule.
     */
    public static final int UNEXPANDED = 2;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private long taskCode;

    private long projectCode;

    private Long workflowCode;

    private String sourceCategory;

    private String sourcePlugin;

    private String sourceConnKey;

    private String sourceAddress;

    private String sourceDatabaseName;

    private String sourceObjectName;

    private String sourceRule;

    /**
     * LITERAL, REGEX, SQL, PARAM or UNKNOWN.
     */
    private String sourceMode;

    private String sinkCategory;

    private String sinkPlugin;

    private String sinkConnKey;

    private String sinkAddress;

    private String sinkDatabaseName;

    private String sinkObjectName;

    private String sinkRule;

    private String sinkMode;

    private Integer stale;

    private Date createTime;
}
