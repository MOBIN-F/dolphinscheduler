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

import org.apache.dolphinscheduler.dao.entity.SeatunnelSavepointBatch;
import org.apache.dolphinscheduler.dao.mapper.SeatunnelSavepointBatchMapper;
import org.apache.dolphinscheduler.dao.repository.BaseDao;
import org.apache.dolphinscheduler.dao.repository.SeatunnelSavepointBatchDao;

import java.util.Optional;

import lombok.NonNull;

import org.springframework.stereotype.Repository;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;

@Repository
public class SeatunnelSavepointBatchDaoImpl extends BaseDao<SeatunnelSavepointBatch, SeatunnelSavepointBatchMapper>
        implements
            SeatunnelSavepointBatchDao {

    public SeatunnelSavepointBatchDaoImpl(@NonNull SeatunnelSavepointBatchMapper seatunnelSavepointBatchMapper) {
        super(seatunnelSavepointBatchMapper);
    }

    @Override
    public Optional<SeatunnelSavepointBatch> queryLast() {
        // a page of one row: LIMIT of every database
        return mybatisMapper.selectPage(new Page<>(1, 1, false), new QueryWrapper<SeatunnelSavepointBatch>().lambda()
                .orderByDesc(SeatunnelSavepointBatch::getId)).getRecords().stream().findFirst();
    }
}
