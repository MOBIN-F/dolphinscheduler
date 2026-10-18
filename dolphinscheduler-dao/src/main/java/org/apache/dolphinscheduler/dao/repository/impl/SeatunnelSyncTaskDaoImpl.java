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

package org.apache.dolphinscheduler.dao.repository.impl;

import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncTask;
import org.apache.dolphinscheduler.dao.mapper.SeatunnelSyncTaskMapper;
import org.apache.dolphinscheduler.dao.repository.BaseDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncTaskDao;

import java.util.Collection;
import java.util.Collections;
import java.util.List;

import lombok.NonNull;

import org.springframework.stereotype.Repository;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;

@Repository
public class SeatunnelSyncTaskDaoImpl extends BaseDao<SeatunnelSyncTask, SeatunnelSyncTaskMapper>
        implements
            SeatunnelSyncTaskDao {

    public SeatunnelSyncTaskDaoImpl(@NonNull SeatunnelSyncTaskMapper seatunnelSyncTaskMapper) {
        super(seatunnelSyncTaskMapper);
    }

    @Override
    public List<SeatunnelSyncTask> queryByTaskCodes(Collection<Long> taskCodes) {
        if (taskCodes.isEmpty()) {
            return Collections.emptyList();
        }
        return mybatisMapper.selectList(new QueryWrapper<SeatunnelSyncTask>().lambda()
                .in(SeatunnelSyncTask::getTaskCode, taskCodes));
    }

    @Override
    public void save(SeatunnelSyncTask task) {
        SeatunnelSyncTask existing = mybatisMapper.selectOne(new QueryWrapper<SeatunnelSyncTask>().lambda()
                .eq(SeatunnelSyncTask::getTaskCode, task.getTaskCode()));
        if (existing == null) {
            mybatisMapper.insert(task);
        } else {
            task.setId(existing.getId());
            mybatisMapper.updateById(task);
        }
    }

    @Override
    public void deleteByTaskCodes(Collection<Long> taskCodes) {
        if (!taskCodes.isEmpty()) {
            mybatisMapper.delete(new QueryWrapper<SeatunnelSyncTask>().lambda()
                    .in(SeatunnelSyncTask::getTaskCode, taskCodes));
        }
    }
}
