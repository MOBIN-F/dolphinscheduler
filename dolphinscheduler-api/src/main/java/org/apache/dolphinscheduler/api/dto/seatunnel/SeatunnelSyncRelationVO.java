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

import org.apache.dolphinscheduler.dao.model.SeatunnelSyncRelationRow;

import java.util.Date;

import lombok.Data;
import lombok.EqualsAndHashCode;

/**
 * A synchronization relation with the runs of its task.
 */
@Data
@EqualsAndHashCode(callSuper = true)
public class SeatunnelSyncRelationVO extends SeatunnelSyncRelationRow {

    /**
     * The task has another version than the one of the last refresh.
     */
    private boolean configChanged;

    /**
     * The number of relations merged into this row by the folding, 1 when not folded.
     */
    private int foldedCount = 1;

    private String lastRunState;

    private Date lastRunStartTime;

    private Date lastRunEndTime;

    private long success7d;

    private long failure7d;

    private long success30d;

    private long failure30d;
}
