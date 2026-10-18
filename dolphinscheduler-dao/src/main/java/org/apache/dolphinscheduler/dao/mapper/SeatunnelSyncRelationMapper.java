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

package org.apache.dolphinscheduler.dao.mapper;

import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncQuery;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncRelationRow;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;

import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.Date;
import java.util.List;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.baomidou.mybatisplus.core.metadata.IPage;

public interface SeatunnelSyncRelationMapper extends BaseMapper<SeatunnelSyncRelation> {

    /**
     * The relations of the existing tasks matching the filters, with their task, workflow and project.
     */
    IPage<SeatunnelSyncRelationRow> queryRelations(IPage<SeatunnelSyncRelationRow> page,
                                                   @Param("q") SeatunnelSyncQuery query);

    List<SeatunnelSyncRelationRow> queryRelationList(@Param("q") SeatunnelSyncQuery query);

    /**
     * @return the number of instances of each task by state, submitted since the time
     */
    List<SeatunnelTaskRunStat> countRunsByState(@Param("taskCodes") Collection<Long> taskCodes,
                                                @Param("since") Date since);

    /**
     * @return the last instance of each task
     */
    List<SeatunnelTaskRunStat> queryLastRuns(@Param("taskCodes") Collection<Long> taskCodes);
}
