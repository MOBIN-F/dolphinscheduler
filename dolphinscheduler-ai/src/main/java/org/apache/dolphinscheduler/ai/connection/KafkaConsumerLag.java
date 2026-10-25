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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

/**
 * The lag of the consumer groups of the Kafka sources: the latest offset of each partition minus the offset the
 * group committed. Only the offsets are read, the groups are not joined.
 */
public final class KafkaConsumerLag {

    private final Duration timeout;

    private final KafkaConnectionBrowser browser;

    public KafkaConsumerLag(Duration timeout) {
        this.timeout = timeout;
        this.browser = new KafkaConnectionBrowser(timeout);
    }

    /**
     * The topics a group reads: names, or regular expressions of names
     */
    public record Topics(List<String> names, List<String> patterns) {
    }

    /**
     * @param committed the offset the group committed, null when it committed none for the partition
     * @param lag       null when the group committed no offset for the partition
     */
    public record PartitionLag(String topic, int partition, long endOffset, Long committed, Long lag) {
    }

    /**
     * @param totalLag  the lag of the partitions with a committed offset, null when there is none
     * @param committed the sum of the committed offsets, the rate of the consumption is its change
     * @param error     why the lag could not be read, null when it was
     */
    public record GroupLag(String group, Long totalLag, long committed, int partitions, int committedPartitions,
                           List<PartitionLag> partitionLags, List<String> missingTopics, String error) {

        static GroupLag failed(String group, String error) {
            return new GroupLag(group, null, 0, 0, 0, List.of(), List.of(), error);
        }
    }

    /**
     * @param connection a registered connection, or one made of the address of an unregistered plaintext source
     * @param groups     the groups and the topics they read
     */
    public Map<String, GroupLag> read(SeatunnelConnection connection, Map<String, Topics> groups) {
        try (Admin admin = Admin.create(browser.properties(connection))) {
            return read(admin, groups, error -> browser.explain(error, connection, null));
        } catch (Exception e) {
            String error = browser.explain(e, connection, null);
            Map<String, GroupLag> lags = new LinkedHashMap<>();
            groups.keySet().forEach(group -> lags.put(group, GroupLag.failed(group, error)));
            return lags;
        }
    }

    Map<String, GroupLag> read(Admin admin, Map<String, Topics> groups,
                               java.util.function.Function<Throwable, String> explain) {
        Map<String, GroupLag> lags = new LinkedHashMap<>();
        // the committed offsets of every group, asked at the same time
        Map<String, KafkaFuture<Map<TopicPartition, OffsetAndMetadata>>> offsets = new LinkedHashMap<>();
        groups.keySet().forEach(group -> offsets.put(group,
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()));

        // the partitions of the topics of every group, once for the connection
        Set<String> names = new LinkedHashSet<>();
        List<Pattern> patterns = new ArrayList<>();
        Map<String, String> invalid = new HashMap<>();
        for (Map.Entry<String, Topics> group : groups.entrySet()) {
            names.addAll(group.getValue().names());
            for (String pattern : group.getValue().patterns()) {
                try {
                    patterns.add(Pattern.compile(pattern));
                } catch (PatternSyntaxException e) {
                    invalid.put(group.getKey(), "invalid topic pattern " + pattern + ": " + e.getDescription());
                }
            }
        }
        Map<String, Integer> partitionCounts = new HashMap<>();
        Set<String> missing = new LinkedHashSet<>();
        try {
            Set<String> all = patterns.isEmpty() ? Set.of()
                    : admin.listTopics(new ListTopicsOptions().listInternal(false).timeoutMs((int) timeout.toMillis()))
                            .names().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            Set<String> described = new LinkedHashSet<>(names);
            all.stream().filter(topic -> patterns.stream().anyMatch(p -> p.matcher(topic).matches()))
                    .forEach(described::add);
            if (!described.isEmpty()) {
                Map<String, KafkaFuture<TopicDescription>> descriptions =
                        admin.describeTopics(described).topicNameValues();
                for (Map.Entry<String, KafkaFuture<TopicDescription>> description : descriptions.entrySet()) {
                    try {
                        List<TopicPartitionInfo> infos = description.getValue()
                                .get(timeout.toMillis(), TimeUnit.MILLISECONDS).partitions();
                        partitionCounts.put(description.getKey(), infos.size());
                    } catch (java.util.concurrent.ExecutionException e) {
                        if (e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException) {
                            missing.add(description.getKey());
                        } else {
                            throw e;
                        }
                    }
                }
            }
        } catch (Exception e) {
            String error = explain.apply(e);
            groups.keySet().forEach(group -> lags.put(group, GroupLag.failed(group, error)));
            return lags;
        }

        Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
        partitionCounts.forEach((topic, count) -> {
            for (int partition = 0; partition < count; partition++) {
                latest.put(new TopicPartition(topic, partition), OffsetSpec.latest());
            }
        });
        Map<TopicPartition, Long> ends = new HashMap<>();
        try {
            if (!latest.isEmpty()) {
                admin.listOffsets(latest).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS)
                        .forEach((partition, info) -> ends.put(partition, info.offset()));
            }
        } catch (Exception e) {
            String error = explain.apply(e);
            groups.keySet().forEach(group -> lags.put(group, GroupLag.failed(group, error)));
            return lags;
        }

        for (Map.Entry<String, Topics> group : groups.entrySet()) {
            String name = group.getKey();
            if (invalid.containsKey(name)) {
                lags.put(name, GroupLag.failed(name, invalid.get(name)));
                continue;
            }
            Map<TopicPartition, OffsetAndMetadata> committed;
            try {
                committed = offsets.get(name).get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                lags.put(name, GroupLag.failed(name, explain.apply(e)));
                continue;
            }
            lags.put(name, lag(name, group.getValue(), ends, committed, missing));
        }
        return lags;
    }

    private static GroupLag lag(String group, Topics topics, Map<TopicPartition, Long> ends,
                                Map<TopicPartition, OffsetAndMetadata> committed, Set<String> missing) {
        List<Pattern> patterns = topics.patterns().stream().map(Pattern::compile).collect(Collectors.toList());
        List<PartitionLag> partitions = ends.entrySet().stream()
                .filter(end -> topics.names().contains(end.getKey().topic())
                        || patterns.stream().anyMatch(p -> p.matcher(end.getKey().topic()).matches()))
                .sorted(Comparator.comparing((Map.Entry<TopicPartition, Long> end) -> end.getKey().topic())
                        .thenComparingInt(end -> end.getKey().partition()))
                .map(end -> {
                    OffsetAndMetadata offset = committed == null ? null : committed.get(end.getKey());
                    Long position = offset == null ? null : offset.offset();
                    Long lag = position == null ? null : Math.max(0, end.getValue() - position);
                    return new PartitionLag(end.getKey().topic(), end.getKey().partition(), end.getValue(),
                            position, lag);
                })
                .collect(Collectors.toList());
        List<PartitionLag> withOffset = partitions.stream().filter(p -> p.committed() != null)
                .collect(Collectors.toList());
        Long total = withOffset.isEmpty() ? null : withOffset.stream().mapToLong(PartitionLag::lag).sum();
        long sum = withOffset.stream().mapToLong(PartitionLag::committed).sum();
        List<String> absent = topics.names().stream().filter(missing::contains).collect(Collectors.toList());
        return new GroupLag(group, total, sum, partitions.size(), withOffset.size(), partitions, absent, null);
    }
}
