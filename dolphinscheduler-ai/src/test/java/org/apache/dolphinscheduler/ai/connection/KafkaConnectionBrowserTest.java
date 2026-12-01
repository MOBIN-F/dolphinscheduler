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

package org.apache.dolphinscheduler.ai.connection;

import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.common.TopicPartition;

import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

public class KafkaConnectionBrowserTest {

    private static ListOffsetsResultInfo info(long offset, long timestamp) {
        return new ListOffsetsResultInfo(offset, timestamp, Optional.empty());
    }

    @Test
    public void testEarliestOfThePartitions() {
        TopicPartition p0 = new TopicPartition("t", 0);
        TopicPartition p1 = new TopicPartition("t", 1);
        TopicPartition p2 = new TopicPartition("t", 2);
        Assertions.assertEquals(1_700_000_000_000L, KafkaConnectionBrowser.earliest(Map.of(
                p0, info(10, 1_700_000_500_000L), p1, info(3, 1_700_000_000_000L), p2, info(-1, -1))));
        // no message in any partition
        Assertions.assertEquals(BrowseNode.EMPTY,
                KafkaConnectionBrowser.earliest(Map.of(p0, info(-1, -1), p1, info(-1, -1))));
        Assertions.assertEquals(BrowseNode.EMPTY, KafkaConnectionBrowser.earliest(Map.of()));
    }

    @Test
    public void testBrowseNode() throws Exception {
        Assertions.assertNull(new BrowseNode("db", "db", false).earliest());
        String json = new ObjectMapper().writeValueAsString(new BrowseNode("t", "t", true, 1_700_000_000_000L));
        Assertions.assertTrue(json.contains("\"earliest\":1700000000000"), json);
    }
}
