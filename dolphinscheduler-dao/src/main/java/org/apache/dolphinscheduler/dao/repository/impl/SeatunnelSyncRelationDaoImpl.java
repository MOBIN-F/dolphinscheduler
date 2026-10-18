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

import org.apache.dolphinscheduler.dao.entity.SeatunnelSyncRelation;
import org.apache.dolphinscheduler.dao.mapper.SeatunnelSyncRelationMapper;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncQuery;
import org.apache.dolphinscheduler.dao.model.SeatunnelSyncRelationRow;
import org.apache.dolphinscheduler.dao.model.SeatunnelTaskRunStat;
import org.apache.dolphinscheduler.dao.repository.BaseDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSyncRelationDao;

import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;

import lombok.NonNull;

import org.springframework.stereotype.Repository;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;

@Repository
public class SeatunnelSyncRelationDaoImpl extends BaseDao<SeatunnelSyncRelation, SeatunnelSyncRelationMapper>
        implements
            SeatunnelSyncRelationDao {

    public SeatunnelSyncRelationDaoImpl(@NonNull SeatunnelSyncRelationMapper seatunnelSyncRelationMapper) {
        super(seatunnelSyncRelationMapper);
    }

    @Override
    public List<SeatunnelSyncRelation> queryByTaskCode(long taskCode) {
        return mybatisMapper.selectList(new QueryWrapper<SeatunnelSyncRelation>().lambda()
                .eq(SeatunnelSyncRelation::getTaskCode, taskCode));
    }

    @Override
    public void replace(long taskCode, List<SeatunnelSyncRelation> relations) {
        mybatisMapper.delete(new QueryWrapper<SeatunnelSyncRelation>().lambda()
                .eq(SeatunnelSyncRelation::getTaskCode, taskCode));
        for (SeatunnelSyncRelation relation : relations) {
            mybatisMapper.insert(relation);
        }
    }

    @Override
    public void deleteByTaskCodes(Collection<Long> taskCodes) {
        if (!taskCodes.isEmpty()) {
            mybatisMapper.delete(new QueryWrapper<SeatunnelSyncRelation>().lambda()
                    .in(SeatunnelSyncRelation::getTaskCode, taskCodes));
        }
    }

    @Override
    public IPage<SeatunnelSyncRelationRow> queryRelations(SeatunnelSyncQuery query, int pageNo, int pageSize) {
        return mybatisMapper.queryRelations(new Page<>(pageNo, pageSize), query);
    }

    @Override
    public List<SeatunnelSyncRelationRow> queryRelationList(SeatunnelSyncQuery query) {
        return mybatisMapper.queryRelationList(query);
    }

    @Override
    public List<SeatunnelTaskRunStat> countRunsByState(Collection<Long> taskCodes, Date since) {
        return taskCodes.isEmpty() ? Collections.emptyList() : mybatisMapper.countRunsByState(taskCodes, since);
    }

    @Override
    public List<SeatunnelTaskRunStat> queryLastRuns(Collection<Long> taskCodes) {
        return taskCodes.isEmpty() ? Collections.emptyList() : mybatisMapper.queryLastRuns(taskCodes);
    }
}
