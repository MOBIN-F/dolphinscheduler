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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaConsumerLagTest {

    private static final Node NODE = new Node(1, "localhost", 9092);

    private final KafkaConsumerLag lag = new KafkaConsumerLag(Duration.ofSeconds(5));

    private Admin admin;

    /** partitions of each topic and the latest offset of each partition */
    private final Map<String, long[]> topics = new LinkedHashMap<>();

    private final Map<String, Map<TopicPartition, OffsetAndMetadata>> committed = new HashMap<>();

    @BeforeEach
    void setUp() {
        admin = mock(Admin.class);
        topics.put("orders", new long[]{100, 50, 0});
        topics.put("logs-a", new long[]{10});
        topics.put("logs-b", new long[]{20});
        topics.put("other", new long[]{5});

        ListTopicsResult list = mock(ListTopicsResult.class);
        when(list.names()).thenReturn(KafkaFuture.completedFuture(topics.keySet()));
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(list);

        when(admin.describeTopics(anyCollection())).thenAnswer(invocation -> {
            Collection<String> names = invocation.getArgument(0);
            Map<String, KafkaFuture<TopicDescription>> values = new LinkedHashMap<>();
            for (String name : names) {
                if (topics.containsKey(name)) {
                    List<TopicPartitionInfo> partitions = new java.util.ArrayList<>();
                    for (int i = 0; i < topics.get(name).length; i++) {
                        partitions.add(new TopicPartitionInfo(i, NODE, List.of(NODE), List.of(NODE)));
                    }
                    values.put(name, KafkaFuture.completedFuture(new TopicDescription(name, false, partitions)));
                } else {
                    KafkaFutureImpl<TopicDescription> failed = new KafkaFutureImpl<>();
                    failed.completeExceptionally(new UnknownTopicOrPartitionException(name));
                    values.put(name, failed);
                }
            }
            DescribeTopicsResult result = mock(DescribeTopicsResult.class);
            when(result.topicNameValues()).thenReturn(values);
            return result;
        });

        when(admin.listOffsets(anyMap())).thenAnswer(invocation -> {
            Map<TopicPartition, ?> requested = invocation.getArgument(0);
            Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> futures = new HashMap<>();
            for (TopicPartition partition : requested.keySet()) {
                long end = topics.get(partition.topic())[partition.partition()];
                futures.put(partition, KafkaFuture.completedFuture(
                        new ListOffsetsResult.ListOffsetsResultInfo(end, -1, Optional.empty())));
            }
            return new ListOffsetsResult(futures);
        });

        when(admin.listConsumerGroupOffsets(any(String.class))).thenAnswer(invocation -> {
            String group = invocation.getArgument(0);
            ListConsumerGroupOffsetsResult result = mock(ListConsumerGroupOffsetsResult.class);
            if ("forbidden".equals(group)) {
                KafkaFutureImpl<Map<TopicPartition, OffsetAndMetadata>> failed = new KafkaFutureImpl<>();
                failed.completeExceptionally(new GroupAuthorizationException("Not authorized"));
                when(result.partitionsToOffsetAndMetadata()).thenReturn(failed);
            } else {
                when(result.partitionsToOffsetAndMetadata())
                        .thenReturn(KafkaFuture.completedFuture(committed.getOrDefault(group, Map.of())));
            }
            return result;
        });
    }

    private static Map.Entry<TopicPartition, OffsetAndMetadata> offset(String topic, int partition, long offset) {
        return Map.entry(new TopicPartition(topic, partition), new OffsetAndMetadata(offset));
    }

    @Test
    void lagOfTheCommittedPartitions() {
        committed.put("ds_seatunnel_1", Map.ofEntries(offset("orders", 0, 90), offset("orders", 1, 50)));
        Map<String, KafkaConsumerLag.GroupLag> lags = lag.read(admin,
                Map.of("ds_seatunnel_1", new KafkaConsumerLag.Topics(List.of("orders"), List.of())),
                Throwable::getMessage);

        KafkaConsumerLag.GroupLag group = lags.get("ds_seatunnel_1");
        Assertions.assertNull(group.error());
        // partition 2 committed nothing
        Assertions.assertEquals(10L, group.totalLag());
        Assertions.assertEquals(3, group.partitions());
        Assertions.assertEquals(2, group.committedPartitions());
        Assertions.assertEquals(140L, group.committed());
        Assertions.assertEquals(new KafkaConsumerLag.PartitionLag("orders", 0, 100, 90L, 10L),
                group.partitionLags().get(0));
        Assertions.assertNull(group.partitionLags().get(2).lag());
    }

    @Test
    void topicsOfAPattern() {
        committed.put("logs", Map.ofEntries(offset("logs-a", 0, 4), offset("logs-b", 0, 20)));
        KafkaConsumerLag.GroupLag group = lag.read(admin,
                Map.of("logs", new KafkaConsumerLag.Topics(List.of(), List.of("logs-.*"))), Throwable::getMessage)
                .get("logs");
        Assertions.assertEquals(6L, group.totalLag());
        Assertions.assertEquals(2, group.partitions());
        Assertions.assertEquals(Set.of("logs-a", "logs-b"),
                Set.copyOf(group.partitionLags().stream().map(KafkaConsumerLag.PartitionLag::topic).toList()));
    }

    @Test
    void noOffsetMissingTopicAndNoPermission() {
        Map<String, KafkaConsumerLag.Topics> groups = new LinkedHashMap<>();
        groups.put("new_group", new KafkaConsumerLag.Topics(List.of("orders", "gone"), List.of()));
        groups.put("forbidden", new KafkaConsumerLag.Topics(List.of("orders"), List.of()));
        groups.put("bad_pattern", new KafkaConsumerLag.Topics(List.of(), List.of("[unclosed")));
        Map<String, KafkaConsumerLag.GroupLag> lags = lag.read(admin, groups, Throwable::getMessage);

        KafkaConsumerLag.GroupLag fresh = lags.get("new_group");
        Assertions.assertNull(fresh.totalLag());
        Assertions.assertEquals(0, fresh.committedPartitions());
        Assertions.assertEquals(List.of("gone"), fresh.missingTopics());
        Assertions.assertTrue(lags.get("forbidden").error().contains("Not authorized"));
        Assertions.assertTrue(lags.get("bad_pattern").error().startsWith("invalid topic pattern"));
    }
}
