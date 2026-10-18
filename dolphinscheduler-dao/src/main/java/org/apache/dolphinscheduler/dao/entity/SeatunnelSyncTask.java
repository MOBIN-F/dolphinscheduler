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
 * The last refresh of the synchronization relations of a SeaTunnel task.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("t_ds_seatunnel_sync_task")
public class SeatunnelSyncTask {

    public static final String OK = "OK";
    public static final String PARTIAL = "PARTIAL";
    public static final String FAILED = "FAILED";

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    private long taskCode;

    private long projectCode;

    private Long workflowCode;

    /**
     * The task version parsed by the refresh, the relations are outdated when the task has another version.
     */
    private Integer taskVersion;

    /**
     * OK, PARTIAL (some regular expressions could not be expanded) or FAILED.
     */
    private String refreshStatus;

    private String message;

    private Integer refreshUser;

    private Date refreshTime;
}
