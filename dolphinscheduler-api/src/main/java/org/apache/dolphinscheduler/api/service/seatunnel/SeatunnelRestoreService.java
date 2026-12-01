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

package org.apache.dolphinscheduler.api.service.seatunnel;

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelClusterDTO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreCandidates;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelRestoreResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.Collection;
import java.util.List;

/**
 * The restore of the SeaTunnel cluster after its maintenance: the DolphinScheduler tasks of the jobs of the last
 * "stop all with savepoint" are recovered from their savepoints.
 */
public interface SeatunnelRestoreService {

    /**
     * @return the running SeaTunnel task instances, before their jobs are stopped
     */
    List<Integer> runningSeatunnelTaskInstances();

    /**
     * Records a "stop all with savepoint": a failure is only logged, e.g. when its table is not created
     *
     * @param taskInstanceIds the SeaTunnel task instances that ran before the stop
     */
    default void recordBatch(User loginUser, List<Integer> taskInstanceIds, List<SeatunnelSavepointResult> results) {
        recordBatch(loginUser, taskInstanceIds, results, java.util.Collections.emptyMap());
    }

    /**
     * Records a "stop with savepoint" of several jobs, with where they ran
     *
     * @param jobs the running jobs by job id, with their DolphinScheduler worker and their nodes of the cluster
     */
    void recordBatch(User loginUser, List<Integer> taskInstanceIds, List<SeatunnelSavepointResult> results,
                     java.util.Map<String, SeatunnelClusterDTO.Job> jobs);

    /**
     * @return the jobs of the last batch which are not restored yet: restorable, or whose task did not stop with
     *         the savepoint yet; none when the batches are not recorded
     */
    List<SeatunnelRestoreCandidates.Item> pendingRestores(User loginUser);

    /**
     * Only for the administrator
     */
    SeatunnelRestoreCandidates candidates(User loginUser);

    /**
     * Recovers the workflow instances restoring the savepoints, only the restorable ones of the last batch. Only for
     * the administrator.
     */
    List<SeatunnelRestoreResult> restore(User loginUser, Collection<Integer> workflowInstanceIds);
}
