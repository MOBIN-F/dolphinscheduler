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

import org.apache.dolphinscheduler.ai.seatunnel.agent.JsonFieldInferrer;
import org.apache.dolphinscheduler.ai.security.SensitiveData;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;

/**
 * Reads a few messages of a topic to show their structure: at most {@link #MAX_MESSAGES}, with the personal data
 * masked. The partitions are assigned, no consumer group is joined and no offset is committed: no consumer of the
 * topic is affected.
 */
public final class KafkaMessagePeeker {

    public static final int MAX_MESSAGES = 5;

    /** a message is cut after that many characters, enough to see its structure */
    static final int MAX_PEEK_CHARS = 20000;

    /** the bytes of a binary value shown in hexadecimal */
    static final int BINARY_PREVIEW_BYTES = 64;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final KafkaConnectionBrowser browser;

    private final Duration timeout;

    public KafkaMessagePeeker(KafkaConnectionBrowser browser, Duration timeout) {
        this.browser = browser;
        this.timeout = timeout;
    }

    /**
     * Where the messages are read from
     */
    public enum Position {
        /** the newest messages of the topic */
        LATEST,
        /** the oldest messages kept by the topic */
        EARLIEST,
        /** the first messages at or after a time */
        TIMESTAMP,
        /** the messages of a partition from an offset */
        OFFSET
    }

    /**
     * @param timestamp epoch milliseconds for {@link Position#TIMESTAMP}
     * @param partition the partition for {@link Position#OFFSET}
     * @param offset    the first offset for {@link Position#OFFSET}
     * @param count     the messages to read, 1 to {@link #MAX_MESSAGES}
     */
    public record PeekRequest(Position position, Long timestamp, Integer partition, Long offset, int count) {

        public PeekRequest {
            if (position == null) {
                position = Position.LATEST;
            }
            count = Math.max(1, Math.min(MAX_MESSAGES, count));
            if (position == Position.TIMESTAMP && (timestamp == null || timestamp < 0)) {
                throw new IllegalArgumentException("the time to read from is required");
            }
            if (position == Position.OFFSET && (partition == null || offset == null || partition < 0 || offset < 0)) {
                throw new IllegalArgumentException("the partition and the offset to read from are required");
            }
        }
    }

    /**
     * @param format    json, text or binary
     * @param value     the value with the personal data masked, the start of a binary value in hexadecimal
     * @param truncated whether the key or the value was cut
     */
    public record PeekedMessage(int partition, long offset, long timestamp, String timestampType, String key,
                                Map<String, String> headers, String value, String format, int valueBytes,
                                boolean truncated) {
    }

    /**
     * @param earliest the first offset kept by the partition
     * @param end      the offset of the next message
     */
    public record PartitionRange(int partition, long earliest, long end) {
    }

    /**
     * @param fields the fields inferred from the JSON messages
     * @param note   why fewer messages are shown, null when there is nothing to tell
     */
    public record PeekResult(String topic, int partitions, List<PartitionRange> ranges, List<PeekedMessage> messages,
                             List<DescribedField> fields, String note) {
    }

    public PeekResult peek(SeatunnelConnection connection, String topic, PeekRequest request) {
        try {
            return read(connection, topic, request);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(browser.explain(e, connection, topic), e);
        }
    }

    private PeekResult read(SeatunnelConnection connection, String topic, PeekRequest request) {
        Properties properties = browser.properties(connection);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(MAX_MESSAGES * 4));
        // A cluster authorizing the consumer groups by prefix: the prefix with a suffix, the offsets are not committed
        String prefix = KafkaConsumerGroups.prefix(connection);
        if (!prefix.isEmpty()) {
            properties.put(ConsumerConfig.GROUP_ID_CONFIG,
                    KafkaConsumerGroups.join(prefix, KafkaConsumerGroups.SAMPLE_SUFFIX));
        }
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
            List<PartitionInfo> infos = consumer.partitionsFor(topic, timeout);
            if (infos == null || infos.isEmpty()) {
                throw new IllegalArgumentException("Topic " + topic + " not found");
            }
            List<TopicPartition> partitions = infos.stream()
                    .map(info -> new TopicPartition(topic, info.partition()))
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .collect(Collectors.toList());
            Map<TopicPartition, Long> beginning = consumer.beginningOffsets(partitions, timeout);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions, timeout);
            Map<TopicPartition, Long> atTime = new LinkedHashMap<>();
            if (request.position() == Position.TIMESTAMP) {
                Map<TopicPartition, Long> times = new LinkedHashMap<>();
                partitions.forEach(partition -> times.put(partition, request.timestamp()));
                consumer.offsetsForTimes(times, timeout).forEach((partition, found) -> atTime.put(partition,
                        found == null ? null : found.offset()));
            }
            List<PartitionRange> ranges = partitions.stream()
                    .map(partition -> new PartitionRange(partition.partition(), beginning.get(partition),
                            end.get(partition)))
                    .collect(Collectors.toList());
            Map<TopicPartition, Long> starts = starts(request, partitions, beginning, end, atTime);
            List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
            if (!starts.isEmpty()) {
                consumer.assign(new ArrayList<>(starts.keySet()));
                starts.forEach(consumer::seek);
                Map<TopicPartition, Long> targets = new LinkedHashMap<>();
                starts.forEach((partition, start) -> targets.put(partition,
                        Math.min(end.get(partition), start + request.count())));
                long deadline = System.currentTimeMillis() + timeout.toMillis();
                while (System.currentTimeMillis() < deadline
                        && targets.entrySet().stream()
                                .anyMatch(target -> consumer.position(target.getKey()) < target.getValue())) {
                    for (ConsumerRecord<byte[], byte[]> record : consumer.poll(Duration.ofMillis(500))) {
                        Long target = targets.get(new TopicPartition(record.topic(), record.partition()));
                        if (target != null && record.offset() < target) {
                            records.add(record);
                        }
                    }
                }
            }
            List<ConsumerRecord<byte[], byte[]>> chosen = select(records, request);
            List<PeekedMessage> messages = chosen.stream().map(KafkaMessagePeeker::message)
                    .collect(Collectors.toList());
            String note = note(request, starts, chosen.size());
            return new PeekResult(topic, partitions.size(), ranges, messages, fields(messages), note);
        }
    }

    /**
     * @param atTime the offset of the first message at or after the time in each partition, null when none
     * @return the offset each partition is read from, without the partitions which have nothing to read
     */
    static Map<TopicPartition, Long> starts(PeekRequest request, List<TopicPartition> partitions,
                                            Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end,
                                            Map<TopicPartition, Long> atTime) {
        Map<TopicPartition, Long> starts = new LinkedHashMap<>();
        for (TopicPartition partition : partitions) {
            long first = beginning.get(partition);
            long last = end.get(partition);
            Long start;
            switch (request.position()) {
                case EARLIEST:
                    start = first;
                    break;
                case TIMESTAMP:
                    start = atTime.get(partition);
                    break;
                case OFFSET:
                    if (partition.partition() != request.partition()) {
                        continue;
                    }
                    if (request.offset() < first || request.offset() >= last) {
                        throw new IllegalArgumentException("the offset " + request.offset() + " is out of the messages "
                                + "of the partition " + request.partition() + ": " + first + " to " + (last - 1)
                                + (first >= last ? " (the partition is empty)" : ""));
                    }
                    start = request.offset();
                    break;
                case LATEST:
                default:
                    start = Math.max(first, last - request.count());
                    break;
            }
            if (start != null && start < last) {
                starts.put(partition, start);
            }
        }
        if (request.position() == Position.OFFSET && starts.isEmpty()
                && partitions.stream().noneMatch(partition -> partition.partition() == request.partition())) {
            throw new IllegalArgumentException("the topic has no partition " + request.partition()
                    + ", its partitions are 0 to " + (partitions.size() - 1));
        }
        return starts;
    }

    /**
     * @return the messages shown: the newest first for {@link Position#LATEST}, else the oldest first
     */
    static <K, V> List<ConsumerRecord<K, V>> select(List<ConsumerRecord<K, V>> records, PeekRequest request) {
        Comparator<ConsumerRecord<K, V>> byTime = Comparator.comparingLong((ConsumerRecord<K, V> r) -> r.timestamp())
                .thenComparingInt(ConsumerRecord::partition).thenComparingLong(ConsumerRecord::offset);
        if (request.position() == Position.OFFSET) {
            byTime = Comparator.comparingLong(ConsumerRecord::offset);
        }
        return records.stream()
                .sorted(request.position() == Position.LATEST ? byTime.reversed() : byTime)
                .limit(request.count())
                .collect(Collectors.toList());
    }

    private static String note(PeekRequest request, Map<TopicPartition, Long> starts, int shown) {
        if (shown > 0) {
            return shown < request.count() ? "only " + shown + " messages from the start position" : null;
        }
        if (request.position() == Position.TIMESTAMP && starts.isEmpty()) {
            return "no message at or after the time";
        }
        return starts.isEmpty() ? "the topic has no message" : "no message was read in time";
    }

    /**
     * @return the message with its personal data masked, a binary value as the start of its bytes
     */
    static PeekedMessage message(ConsumerRecord<byte[], byte[]> record) {
        Text key = text(record.key());
        Text value = text(record.value());
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), text(header.value()).shown);
        }
        return new PeekedMessage(record.partition(), record.offset(), record.timestamp(),
                record.timestampType() == null ? null : record.timestampType().name, key.shown, headers, value.shown,
                value.format, record.value() == null ? 0 : record.value().length, key.truncated || value.truncated);
    }

    private record Text(String shown, String format, boolean truncated) {
    }

    /**
     * @return the masked text of bytes, null for null; the start of binary bytes in hexadecimal
     */
    private static Text text(byte[] bytes) {
        if (bytes == null) {
            return new Text(null, "text", false);
        }
        String decoded;
        try {
            decoded = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            StringBuilder hex = new StringBuilder();
            for (int i = 0; i < Math.min(bytes.length, BINARY_PREVIEW_BYTES); i++) {
                hex.append(String.format("%02x ", bytes[i] & 0xff));
            }
            return new Text(hex.toString().trim(), "binary", bytes.length > BINARY_PREVIEW_BYTES);
        }
        String format = "text";
        String trimmed = decoded.trim();
        if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
            try {
                JsonNode node = MAPPER.readTree(trimmed);
                if (node != null && node.isContainerNode()) {
                    format = "json";
                }
            } catch (Exception e) {
                // not JSON
            }
        }
        String masked = SensitiveData.maskSample(decoded);
        boolean truncated = masked.length() > MAX_PEEK_CHARS;
        return new Text(truncated ? masked.substring(0, MAX_PEEK_CHARS) : masked, format, truncated);
    }

    /**
     * @return the fields of the JSON messages, as the assistant infers them
     */
    static List<DescribedField> fields(List<PeekedMessage> messages) {
        ArrayNode records = MAPPER.createArrayNode();
        for (PeekedMessage message : messages) {
            if (!"json".equals(message.format()) || message.truncated()) {
                continue;
            }
            try {
                JsonNode node = MAPPER.readTree(message.value());
                if (node != null && node.isObject()) {
                    records.add(node);
                }
            } catch (Exception e) {
                // masked into another text
            }
        }
        return records.isEmpty() ? List.of() : JsonFieldInferrer.records(records).fields();
    }
}
