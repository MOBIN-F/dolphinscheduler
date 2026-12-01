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

import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets.Kind;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets.PartitionPlan;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets.Plan;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets.StartPosition;
import org.apache.dolphinscheduler.ai.connection.KafkaConsumerOffsets.Status;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class KafkaConsumerOffsetsTest {

    private static final Node NODE = new Node(1, "k", 9092);

    private final KafkaConsumerOffsets offsets = new KafkaConsumerOffsets(Duration.ofSeconds(1));

    private Admin admin;

    /** the earliest and the end offset of each partition of the topic orders */
    private final long[][] orders = {{10, 100}, {0, 50}, {0, 0}};

    /** the offset of the first message from the asked time */
    private final Map<Integer, Long> atTime = new HashMap<>();

    private final Map<TopicPartition, OffsetAndMetadata> committed = new LinkedHashMap<>();

    @BeforeEach
    void setUp() {
        admin = mock(Admin.class);
        when(admin.describeTopics(anyCollection())).thenAnswer(invocation -> {
            Collection<String> names = invocation.getArgument(0);
            Map<String, KafkaFuture<TopicDescription>> values = new LinkedHashMap<>();
            for (String name : names) {
                List<TopicPartitionInfo> partitions = new ArrayList<>();
                for (int i = 0; i < orders.length; i++) {
                    partitions.add(new TopicPartitionInfo(i, NODE, List.of(NODE), List.of(NODE)));
                }
                values.put(name, KafkaFuture.completedFuture(new TopicDescription(name, false, partitions)));
            }
            DescribeTopicsResult result = mock(DescribeTopicsResult.class);
            when(result.topicNameValues()).thenReturn(values);
            return result;
        });
        when(admin.listOffsets(anyMap())).thenAnswer(invocation -> {
            Map<TopicPartition, OffsetSpec> requested = invocation.getArgument(0);
            Map<TopicPartition, KafkaFuture<ListOffsetsResultInfo>> futures = new HashMap<>();
            requested.forEach((partition, spec) -> {
                long[] range = orders[partition.partition()];
                long offset = spec instanceof OffsetSpec.EarliestSpec ? range[0]
                        : spec instanceof OffsetSpec.LatestSpec ? range[1]
                                : atTime.getOrDefault(partition.partition(), -1L);
                futures.put(partition, KafkaFuture.completedFuture(new ListOffsetsResultInfo(offset,
                        spec instanceof OffsetSpec.TimestampSpec && offset >= 0 ? 1_700_000_000_000L : -1,
                        Optional.empty())));
            });
            return new ListOffsetsResult(futures);
        });
        when(admin.listConsumerGroupOffsets(anyString())).thenAnswer(invocation -> {
            ListConsumerGroupOffsetsResult result = mock(ListConsumerGroupOffsetsResult.class);
            when(result.partitionsToOffsetAndMetadata())
                    .thenReturn(KafkaFuture.completedFuture(new HashMap<>(committed)));
            return result;
        });
    }

    private static KafkaConsumerLag.Topics orders() {
        return new KafkaConsumerLag.Topics(List.of("orders"), List.of());
    }

    private void commit(int partition, long offset) {
        committed.put(new TopicPartition("orders", partition), new OffsetAndMetadata(offset));
    }

    @Test
    public void testStatusOfANewGroup() throws Exception {
        // the first message of partition 0 with a time
        atTime.put(0, 10L);
        Status status = offsets.read(admin, "g", orders());
        Assertions.assertFalse(status.initialized());
        Assertions.assertFalse(status.expired());
        Assertions.assertNull(status.totalLag());
        Assertions.assertEquals(3, status.partitions().size());
        Assertions.assertEquals(1_700_000_000_000L, status.earliestTime());
    }

    @Test
    public void testStatusOfACommittedGroup() throws Exception {
        commit(0, 90);
        commit(1, 50);
        commit(2, 0);
        Status status = offsets.read(admin, "g", orders());
        Assertions.assertTrue(status.initialized());
        Assertions.assertFalse(status.expired());
        Assertions.assertEquals(10L, status.totalLag());
        // the messages before 10 were deleted by the retention of the topic
        commit(0, 5);
        Assertions.assertTrue(offsets.read(admin, "g", orders()).expired());
    }

    @Test
    public void testPlanOfTheLatest() throws Exception {
        Plan plan = offsets.plan(admin, "g", orders(), new StartPosition(Kind.LATEST, null));
        Assertions.assertEquals(List.of(100L, 50L, 0L),
                plan.partitions().stream().map(PartitionPlan::target).collect(java.util.stream.Collectors.toList()));
        // a new group skips the messages kept by the topic
        Assertions.assertEquals(90 + 50, plan.skipped());
        Assertions.assertEquals(0, plan.reread());
        Assertions.assertEquals(0, plan.pending());
    }

    @Test
    public void testPlanOfTheEarliestRereads() throws Exception {
        commit(0, 90);
        commit(1, 50);
        Plan plan = offsets.plan(admin, "g", orders(), new StartPosition(Kind.EARLIEST, null));
        Assertions.assertEquals(0, plan.skipped());
        Assertions.assertEquals(80 + 50, plan.reread());
        Assertions.assertEquals(90 + 50, plan.pending());
    }

    @Test
    public void testPlanOfATime() throws Exception {
        commit(0, 20);
        atTime.put(0, 60L);
        // partition 1: no message from the time, partition 2: empty
        Plan plan = offsets.plan(admin, "g", orders(), new StartPosition(Kind.TIMESTAMP, 1_700_000_000_000L));
        Assertions.assertEquals(List.of(60L, 50L, 0L),
                plan.partitions().stream().map(PartitionPlan::target).collect(java.util.stream.Collectors.toList()));
        Assertions.assertEquals(40 + 50, plan.skipped());
    }

    @Test
    public void testTarget() {
        StartPosition time = new StartPosition(Kind.TIMESTAMP, 1L);
        Assertions.assertEquals(100, KafkaConsumerOffsets.target(time, 10, 100, -1L));
        Assertions.assertEquals(10, KafkaConsumerOffsets.target(time, 10, 100, 3L));
        Assertions.assertEquals(42, KafkaConsumerOffsets.target(time, 10, 100, 42L));
        Assertions.assertEquals(10, KafkaConsumerOffsets.target(new StartPosition(Kind.EARLIEST, null), 10, 100,
                null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new StartPosition(Kind.TIMESTAMP, null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new StartPosition(null, null));
    }

    @Test
    public void testExpiredOffsetIsNotReread() {
        // the committed offset was deleted: the job would fail, it starts from the earliest one kept
        PartitionPlan plan = new PartitionPlan("orders", 0, 5L, 10, 10, 100);
        Assertions.assertEquals(0, plan.skipped());
        Assertions.assertEquals(0, plan.reread());
    }

    @Test
    public void testDifferences() {
        TopicPartition p0 = new TopicPartition("orders", 0);
        TopicPartition p1 = new TopicPartition("orders", 1);
        Map<TopicPartition, OffsetAndMetadata> expected = Map.of(p0, new OffsetAndMetadata(10),
                p1, new OffsetAndMetadata(20));
        Assertions.assertTrue(KafkaConsumerOffsets.differences(expected, expected).isEmpty());
        List<String> different = KafkaConsumerOffsets.differences(expected, Map.of(p0, new OffsetAndMetadata(11)));
        Assertions.assertEquals(2, different.size(), String.join(", ", different));
    }

    @Test
    public void testNoPartition() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> offsets.plan(admin, "g",
                new KafkaConsumerLag.Topics(List.of(), List.of()), new StartPosition(Kind.LATEST, null)));
    }
}
