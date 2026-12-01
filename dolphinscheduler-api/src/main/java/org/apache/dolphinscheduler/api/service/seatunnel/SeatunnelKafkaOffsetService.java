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

import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartPlanVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.KafkaStartStatusVO;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.List;

/**
 * The start position of the Kafka sources of the SeaTunnel tasks, kept as the committed offsets of their consumer
 * groups: chosen once, it is not repeated by the restarts, the retries or the reruns of the tasks.
 */
public interface SeatunnelKafkaOffsetService {

    /**
     * @return the offsets of the groups of the Kafka sources of a task
     */
    List<KafkaStartStatusVO> status(User loginUser, long projectCode, long taskCode);

    /**
     * @param taskCodes the tasks started, empty for all the tasks of the workflow
     * @return the offsets of the groups of the Kafka sources of the SeaTunnel tasks started
     */
    List<KafkaStartStatusVO> startCheck(User loginUser, long projectCode, long workflowCode, List<Long> taskCodes);

    /**
     * @param kind LATEST, EARLIEST or TIMESTAMP
     * @return the offsets the group would start from, nothing is changed
     */
    KafkaStartPlanVO preview(User loginUser, long projectCode, long taskCode, int sourceIndex, String kind,
                             Long timestamp);

    /**
     * Commits the offsets of the start position for the group of the source, the task must not run
     */
    KafkaStartPlanVO apply(User loginUser, long projectCode, long taskCode, int sourceIndex, String kind,
                           Long timestamp);
}
