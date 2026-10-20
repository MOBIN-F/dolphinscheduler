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

import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncFilters;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncQueryRequest;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRefreshResult;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncRelationVO;
import org.apache.dolphinscheduler.api.dto.seatunnel.SeatunnelSyncSummary;
import org.apache.dolphinscheduler.api.utils.PageInfo;
import org.apache.dolphinscheduler.dao.entity.User;

import java.util.List;

/**
 * The synchronization relations of the SeaTunnel tasks: the source objects (tables, topics) written to the sink
 * objects, found by parsing the configs and expanding their regular expressions. Refreshed by the users only.
 */
public interface SeatunnelSyncService {

    PageInfo<SeatunnelSyncRelationVO> relations(User loginUser, SeatunnelSyncQueryRequest request, int pageNo,
                                                int pageSize);

    SeatunnelSyncSummary summary(User loginUser, SeatunnelSyncQueryRequest request);

    SeatunnelSyncFilters filters(User loginUser);

    /**
     * @return the relations matching the filters as CSV, with a BOM so that Excel reads UTF-8
     */
    String exportCsv(User loginUser, SeatunnelSyncQueryRequest request);

    /**
     * Refresh the relations of the SeaTunnel tasks of the visible projects, all of them when no task is given.
     */
    SeatunnelSyncRefreshResult refresh(User loginUser, List<Long> taskCodes);

    /**
     * @return the name of a SeaTunnel task from its config: {@code <source type>_<source object>_to_<sink
     *         type>_<sink object>[_stream]}
     */
    String taskName(String script);
}
