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
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSavepointResult;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.List;

/**
 * The health of the SeaTunnel Zeta cluster, for the monitor.
 */
public interface SeatunnelClusterService {

    /**
     * @return the overview, the nodes and the running jobs of the cluster, at most a few seconds old
     */
    SeatunnelClusterDTO cluster();

    /**
     * Stops a job of the cluster with a savepoint: a DolphinScheduler task that runs it ends as stopped, its next run
     * restores the job. Only for the administrator.
     *
     * @return the result, the savepoint may still go on when the cluster did not answer in time
     * @throws org.apache.dolphinscheduler.api.exceptions.ServiceException when the cluster refused it
     */
    SeatunnelSavepointResult savepoint(User loginUser, String jobId);

    /**
     * Stops all the running jobs of the cluster with a savepoint, e.g. before the cluster is maintained. Only for the
     * administrator.
     *
     * @return the result of each job
     */
    default List<SeatunnelSavepointResult> savepointAll(User loginUser) {
        return savepointAll(loginUser, null);
    }

    /**
     * Stops running jobs of the cluster with a savepoint, e.g. the jobs of a node before it is maintained. Only for
     * the administrator. The jobs of the last batch must be restored before some jobs are stopped, else they could
     * not be restored with one click any more; all the jobs can be stopped anyway.
     *
     * @param jobIds the jobs to stop, all the running jobs when empty
     * @return the result of each job
     */
    List<SeatunnelSavepointResult> savepointAll(User loginUser, List<String> jobIds);
}
