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
 * A "stop all with savepoint" of the SeaTunnel cluster: the jobs it stopped and the SeaTunnel task instances that
 * ran then, for the restore of the cluster after its maintenance.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("t_ds_seatunnel_savepoint_batch")
public class SeatunnelSavepointBatch {

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    private Integer operatorId;

    private String operatorName;

    private Date createTime;

    /**
     * JSON: the jobs the savepoint was triggered for, [{"jobId": "...", "jobName": "..."}]
     */
    private String jobs;

    /**
     * JSON: the ids of the SeaTunnel task instances that ran when the jobs were stopped
     */
    private String taskInstanceIds;
}
