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
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

/**
 * The start position of the Kafka source of a task, kept as the committed offsets of its own consumer group: the job
 * starts from them ({@code start_mode = "group_offsets"}), so a start chosen once is not repeated by the restarts,
 * the retries or the reruns of the task. The offsets are read and set with the admin client, the group is not joined.
 */
public final class KafkaConsumerOffsets {

    private final Duration timeout;

    private final KafkaConnectionBrowser browser;

    public KafkaConsumerOffsets(Duration timeout) {
        this.timeout = timeout;
        this.browser = new KafkaConnectionBrowser(timeout);
    }

    /**
     * Where the group starts
     */
    public enum Kind {
        /** the new messages only */
        LATEST,
        /** all the messages kept by the topic */
        EARLIEST,
        /** the messages from a time */
        TIMESTAMP
    }

    /**
     * @param timestamp the time in epoch milliseconds for {@link Kind#TIMESTAMP}
     */
    public record StartPosition(Kind kind, Long timestamp) {

        public StartPosition {
            if (kind == null) {
                throw new IllegalArgumentException("the start position is required");
            }
            if (kind == Kind.TIMESTAMP && (timestamp == null || timestamp < 0)) {
                throw new IllegalArgumentException("the time of the start position is required");
            }
        }

        @Override
        public String toString() {
            return kind == Kind.TIMESTAMP ? "TIMESTAMP " + java.time.Instant.ofEpochMilli(timestamp) : kind.name();
        }
    }

    /**
     * @param earliest     the first offset kept by the topic
     * @param end          the offset of the next message
     * @param committed    the offset committed by the group, null when it committed none
     * @param earliestTime the time of the earliest message, null when the partition is empty or it is unknown
     */
    public record PartitionOffsets(String topic, int partition, long earliest, long end, Long committed,
                                   Long earliestTime) {

        /**
         * @return whether the committed offset is out of the messages kept by the topic: the job fails at its start
         */
        public boolean expired() {
            return committed != null && (committed < earliest || committed > end);
        }

        public Long lag() {
            return committed == null ? null : Math.max(0, end - committed);
        }
    }

    /**
     * The offsets of a group
     *
     * @param initialized   whether the group committed an offset for every partition: else the job fails at its start
     * @param expired       whether a committed offset is out of the messages kept by the topic
     * @param missingTopics the topics not found in the cluster
     */
    public record Status(String group, List<PartitionOffsets> partitions, boolean initialized, boolean expired,
                         Long totalLag, Long earliestTime, List<String> missingTopics) {

        static Status of(String group, List<PartitionOffsets> partitions, List<String> missingTopics) {
            boolean initialized = !partitions.isEmpty() && partitions.stream().allMatch(p -> p.committed() != null);
            boolean expired = partitions.stream().anyMatch(PartitionOffsets::expired);
            List<PartitionOffsets> committed = partitions.stream().filter(p -> p.committed() != null)
                    .collect(Collectors.toList());
            Long lag = committed.isEmpty() ? null : committed.stream().mapToLong(PartitionOffsets::lag).sum();
            Long earliestTime = partitions.stream().map(PartitionOffsets::earliestTime)
                    .filter(time -> time != null).min(Long::compare).orElse(null);
            return new Status(group, partitions, initialized, expired, lag, earliestTime, missingTopics);
        }
    }

    /**
     * @param target the offset the group starts from
     */
    public record PartitionPlan(String topic, int partition, Long committed, long target, long earliest, long end) {

        /**
         * @return the messages not read: from the committed offset (from the earliest one without it) to the target
         */
        public long skipped() {
            long from = committed == null || committed < earliest ? earliest : Math.min(committed, end);
            return Math.max(0, target - from);
        }

        /**
         * @return the messages read again: from the target to the committed offset
         */
        public long reread() {
            return committed == null || committed < earliest ? 0 : Math.max(0, Math.min(committed, end) - target);
        }
    }

    /**
     * @param skipped the messages not read by the job
     * @param reread  the messages read again by the job
     * @param pending the messages the job reads when it starts: from the target to the end
     */
    public record Plan(String group, StartPosition position, List<PartitionPlan> partitions, long skipped,
                       long reread, long pending) {

        static Plan of(String group, StartPosition position, List<PartitionPlan> partitions) {
            return new Plan(group, position, partitions,
                    partitions.stream().mapToLong(PartitionPlan::skipped).sum(),
                    partitions.stream().mapToLong(PartitionPlan::reread).sum(),
                    partitions.stream().mapToLong(p -> Math.max(0, p.end() - p.target())).sum());
        }
    }

    /**
     * @return the offsets of the group in the partitions of its topics
     */
    public Status read(SeatunnelConnection connection, String group, KafkaConsumerLag.Topics topics) {
        try (Admin admin = Admin.create(browser.properties(connection))) {
            return read(admin, group, topics);
        } catch (Exception e) {
            throw failure(e, connection);
        }
    }

    /**
     * @return the offsets the group would start from, nothing is changed
     */
    public Plan preview(SeatunnelConnection connection, String group, KafkaConsumerLag.Topics topics,
                        StartPosition position) {
        try (Admin admin = Admin.create(browser.properties(connection))) {
            return plan(admin, group, topics, position);
        } catch (Exception e) {
            throw failure(e, connection);
        }
    }

    /**
     * Commits the offsets of the start position for the group, computed again at the time of the change, and checks
     * them. The job of the group must not run: it would commit its own offsets at its next checkpoint.
     *
     * @return the plan applied
     */
    public Plan apply(SeatunnelConnection connection, String group, KafkaConsumerLag.Topics topics,
                      StartPosition position) {
        try (Admin admin = Admin.create(browser.properties(connection))) {
            Plan plan = plan(admin, group, topics, position);
            Map<TopicPartition, OffsetAndMetadata> offsets = new LinkedHashMap<>();
            plan.partitions().forEach(p -> offsets.put(new TopicPartition(p.topic(), p.partition()),
                    new OffsetAndMetadata(p.target(), "set by DolphinScheduler: " + position)));
            admin.alterConsumerGroupOffsets(group, offsets).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            Map<TopicPartition, OffsetAndMetadata> written = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            List<String> different = differences(offsets, written);
            if (!different.isEmpty()) {
                throw new IllegalStateException("the offsets of the group " + group + " were not all committed: "
                        + String.join(", ", different));
            }
            return plan;
        } catch (IllegalStateException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw failure(e, connection);
        }
    }

    Status read(Admin admin, String group, KafkaConsumerLag.Topics topics) throws Exception {
        Partitions partitions = partitions(admin, topics);
        Map<TopicPartition, Long> earliest = offsets(admin, partitions.list, OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(admin, partitions.list, OffsetSpec.latest());
        Map<TopicPartition, Long> times = earliestTimes(admin, partitions.list);
        Map<TopicPartition, OffsetAndMetadata> committed = committed(admin, group);
        List<PartitionOffsets> offsets = partitions.list.stream()
                .map(partition -> new PartitionOffsets(partition.topic(), partition.partition(),
                        earliest.get(partition), end.get(partition),
                        committed.get(partition) == null ? null : committed.get(partition).offset(),
                        times.get(partition)))
                .collect(Collectors.toList());
        return Status.of(group, offsets, partitions.missing);
    }

    Plan plan(Admin admin, String group, KafkaConsumerLag.Topics topics, StartPosition position) throws Exception {
        Partitions partitions = partitions(admin, topics);
        if (partitions.list.isEmpty()) {
            throw new IllegalArgumentException("no partition found for the topics "
                    + String.join(", ", partitions.missing.isEmpty() ? topics.names() : partitions.missing));
        }
        Map<TopicPartition, Long> earliest = offsets(admin, partitions.list, OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(admin, partitions.list, OffsetSpec.latest());
        Map<TopicPartition, Long> atTime = position.kind() == Kind.TIMESTAMP
                ? offsets(admin, partitions.list, OffsetSpec.forTimestamp(position.timestamp()))
                : Map.of();
        Map<TopicPartition, OffsetAndMetadata> committed = committed(admin, group);
        List<PartitionPlan> plans = new ArrayList<>();
        for (TopicPartition partition : partitions.list) {
            OffsetAndMetadata offset = committed.get(partition);
            long first = earliest.get(partition);
            long last = end.get(partition);
            plans.add(new PartitionPlan(partition.topic(), partition.partition(),
                    offset == null ? null : offset.offset(),
                    target(position, first, last, atTime.get(partition)), first, last));
        }
        return Plan.of(group, position, plans);
    }

    /**
     * @param atTime the offset of the first message from the time, -1 when there is none
     * @return the offset the group starts from in a partition
     */
    static long target(StartPosition position, long earliest, long end, Long atTime) {
        switch (position.kind()) {
            case EARLIEST:
                return earliest;
            case TIMESTAMP:
                // no message from the time: the next one
                return atTime == null || atTime < 0 ? end : Math.max(earliest, Math.min(atTime, end));
            case LATEST:
            default:
                return end;
        }
    }

    static List<String> differences(Map<TopicPartition, OffsetAndMetadata> expected,
                                    Map<TopicPartition, OffsetAndMetadata> written) {
        List<String> different = new ArrayList<>();
        expected.forEach((partition, offset) -> {
            OffsetAndMetadata actual = written == null ? null : written.get(partition);
            if (actual == null || actual.offset() != offset.offset()) {
                different.add(partition + " is " + (actual == null ? "not committed" : actual.offset())
                        + " instead of " + offset.offset());
            }
        });
        return different;
    }

    private IllegalStateException failure(Exception error, SeatunnelConnection connection) {
        if (error instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        return new IllegalStateException(browser.explain(error, connection, null), error);
    }

    private record Partitions(List<TopicPartition> list, List<String> missing) {
    }

    /**
     * @return the partitions of the topics, the names and the topics matching the patterns, sorted
     */
    private Partitions partitions(Admin admin, KafkaConsumerLag.Topics topics) throws Exception {
        List<Pattern> patterns = new ArrayList<>();
        for (String pattern : topics.patterns()) {
            try {
                patterns.add(Pattern.compile(pattern));
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException("invalid topic pattern " + pattern + ": " + e.getDescription());
            }
        }
        Set<String> described = new LinkedHashSet<>(topics.names());
        if (!patterns.isEmpty()) {
            admin.listTopics(new ListTopicsOptions().listInternal(false).timeoutMs((int) timeout.toMillis()))
                    .names().get(timeout.toMillis(), TimeUnit.MILLISECONDS).stream()
                    .filter(topic -> patterns.stream().anyMatch(p -> p.matcher(topic).matches()))
                    .sorted().forEach(described::add);
        }
        List<TopicPartition> list = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        if (described.isEmpty()) {
            return new Partitions(list, missing);
        }
        Map<String, KafkaFuture<TopicDescription>> descriptions = admin.describeTopics(described).topicNameValues();
        for (Map.Entry<String, KafkaFuture<TopicDescription>> description : descriptions.entrySet()) {
            try {
                description.getValue().get(timeout.toMillis(), TimeUnit.MILLISECONDS).partitions()
                        .forEach(info -> list.add(new TopicPartition(description.getKey(), info.partition())));
            } catch (ExecutionException e) {
                if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                    missing.add(description.getKey());
                } else {
                    throw e;
                }
            }
        }
        list.sort(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
        return new Partitions(list, missing);
    }

    private Map<TopicPartition, Long> offsets(Admin admin, List<TopicPartition> partitions,
                                              OffsetSpec spec) throws Exception {
        Map<TopicPartition, Long> offsets = new LinkedHashMap<>();
        if (partitions.isEmpty()) {
            return offsets;
        }
        Map<TopicPartition, OffsetSpec> specs = new LinkedHashMap<>();
        partitions.forEach(partition -> specs.put(partition, spec));
        admin.listOffsets(specs).all().get(timeout.toMillis(), TimeUnit.MILLISECONDS)
                .forEach((partition, info) -> offsets.put(partition, info.offset()));
        return offsets;
    }

    /**
     * @return the time of the earliest message of each partition, without the empty partitions; none when it can not
     *         be read, the time is only shown
     */
    private Map<TopicPartition, Long> earliestTimes(Admin admin, List<TopicPartition> partitions) {
        Map<TopicPartition, Long> times = new LinkedHashMap<>();
        if (partitions.isEmpty()) {
            return times;
        }
        try {
            Map<TopicPartition, OffsetSpec> specs = new LinkedHashMap<>();
            partitions.forEach(partition -> specs.put(partition, OffsetSpec.forTimestamp(0L)));
            Map<TopicPartition, ListOffsetsResultInfo> infos = admin.listOffsets(specs).all()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            infos.forEach((partition, info) -> {
                if (info.offset() >= 0 && info.timestamp() >= 0) {
                    times.put(partition, info.timestamp());
                }
            });
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
        return times;
    }

    private Map<TopicPartition, OffsetAndMetadata> committed(Admin admin, String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
                .partitionsToOffsetAndMetadata().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        Map<TopicPartition, OffsetAndMetadata> present = new LinkedHashMap<>();
        if (committed != null) {
            committed.forEach((partition, offset) -> {
                if (offset != null) {
                    present.put(partition, offset);
                }
            });
        }
        return present;
    }
}
