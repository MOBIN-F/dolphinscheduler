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

package org.apache.dolphinscheduler.dao.model;

import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;

import java.util.Date;

import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * A synchronization relation with its task, workflow and project, and the state of the last refresh.
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class SeatunnelSyncRelationRow extends SeatunnelSyncRelation {

    private String taskName;

    /**
     * The current version of the task.
     */
    private Integer taskVersion;

    private String workflowName;

    /**
     * 0 offline, 1 online.
     */
    private Integer releaseState;

    private String projectName;

    private String refreshStatus;

    /**
     * The task version parsed by the last refresh.
     */
    private Integer refreshTaskVersion;

    private String refreshMessage;

    private Date refreshTime;
}
