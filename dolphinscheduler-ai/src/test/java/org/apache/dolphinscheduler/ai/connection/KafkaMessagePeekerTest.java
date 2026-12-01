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

import org.apache.dolphinscheduler.ai.connection.KafkaMessagePeeker.PeekRequest;
import org.apache.dolphinscheduler.ai.connection.KafkaMessagePeeker.PeekedMessage;
import org.apache.dolphinscheduler.ai.connection.KafkaMessagePeeker.Position;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class KafkaMessagePeekerTest {

    private static final TopicPartition P0 = new TopicPartition("orders", 0);
    private static final TopicPartition P1 = new TopicPartition("orders", 1);
    private static final TopicPartition P2 = new TopicPartition("orders", 2);
    private static final List<TopicPartition> PARTITIONS = Arrays.asList(P0, P1, P2);

    /** partition 0: 10 to 100, partition 1: 0 to 3, partition 2: empty */
    private static final Map<TopicPartition, Long> BEGINNING = Map.of(P0, 10L, P1, 0L, P2, 0L);
    private static final Map<TopicPartition, Long> END = Map.of(P0, 100L, P1, 3L, P2, 0L);

    private static PeekRequest request(Position position) {
        return new PeekRequest(position, position == Position.TIMESTAMP ? 1L : null,
                position == Position.OFFSET ? 0 : null, position == Position.OFFSET ? 50L : null, 5);
    }

    private static ConsumerRecord<byte[], byte[]> record(int partition, long offset, long timestamp, String value) {
        RecordHeaders headers = new RecordHeaders();
        headers.add("trace", "abc".getBytes(StandardCharsets.UTF_8));
        return new ConsumerRecord<>("orders", partition, offset, timestamp, TimestampType.CREATE_TIME, 1,
                value == null ? 0 : value.length(), "k".getBytes(StandardCharsets.UTF_8),
                value == null ? null : value.getBytes(StandardCharsets.UTF_8), headers, Optional.empty());
    }

    @Test
    public void testTheCountIsAtMostFive() {
        Assertions.assertEquals(5, new PeekRequest(Position.LATEST, null, null, null, 100).count());
        Assertions.assertEquals(1, new PeekRequest(Position.LATEST, null, null, null, 0).count());
        Assertions.assertEquals(3, new PeekRequest(null, null, null, null, 3).count());
        Assertions.assertEquals(Position.LATEST, new PeekRequest(null, null, null, null, 3).position());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new PeekRequest(Position.TIMESTAMP, null, null, null, 5));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new PeekRequest(Position.OFFSET, null, 0, null, 5));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new PeekRequest(Position.OFFSET, null, null, 3L, 5));
    }

    @Test
    public void testWhereThePartitionsAreRead() {
        // the newest five of each partition, not before the earliest kept; an empty partition is not read
        Assertions.assertEquals(Map.of(P0, 95L, P1, 0L),
                KafkaMessagePeeker.starts(request(Position.LATEST), PARTITIONS, BEGINNING, END, Map.of()));
        Assertions.assertEquals(Map.of(P0, 10L, P1, 0L),
                KafkaMessagePeeker.starts(request(Position.EARLIEST), PARTITIONS, BEGINNING, END, Map.of()));
        // no message from the time in partition 1
        Map<TopicPartition, Long> atTime = new HashMap<>();
        atTime.put(P0, 60L);
        atTime.put(P1, null);
        Assertions.assertEquals(Map.of(P0, 60L),
                KafkaMessagePeeker.starts(request(Position.TIMESTAMP), PARTITIONS, BEGINNING, END, atTime));
        Assertions.assertEquals(Map.of(P0, 50L),
                KafkaMessagePeeker.starts(request(Position.OFFSET), PARTITIONS, BEGINNING, END, Map.of()));
    }

    @Test
    public void testAnOffsetOutOfThePartition() {
        IllegalArgumentException deleted = Assertions.assertThrows(IllegalArgumentException.class,
                () -> KafkaMessagePeeker.starts(new PeekRequest(Position.OFFSET, null, 0, 5L, 5), PARTITIONS,
                        BEGINNING, END, Map.of()));
        Assertions.assertTrue(deleted.getMessage().contains("10 to 99"), deleted.getMessage());
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> KafkaMessagePeeker.starts(new PeekRequest(Position.OFFSET, null, 0, 100L, 5), PARTITIONS,
                        BEGINNING, END, Map.of()));
        IllegalArgumentException empty = Assertions.assertThrows(IllegalArgumentException.class,
                () -> KafkaMessagePeeker.starts(new PeekRequest(Position.OFFSET, null, 2, 0L, 5), PARTITIONS,
                        BEGINNING, END, Map.of()));
        Assertions.assertTrue(empty.getMessage().contains("empty"), empty.getMessage());
        IllegalArgumentException missing = Assertions.assertThrows(IllegalArgumentException.class,
                () -> KafkaMessagePeeker.starts(new PeekRequest(Position.OFFSET, null, 7, 0L, 5), PARTITIONS,
                        BEGINNING, END, Map.of()));
        Assertions.assertTrue(missing.getMessage().contains("0 to 2"), missing.getMessage());
    }

    @Test
    public void testTheMessagesShown() {
        List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            records.add(record(0, 95 + i, 1000 + i * 10, "{}"));
        }
        for (int i = 0; i < 3; i++) {
            records.add(record(1, i, 1005 + i * 10, "{}"));
        }
        // the newest first
        Assertions.assertEquals(Arrays.asList(1040L, 1030L, 1025L, 1020L, 1015L),
                KafkaMessagePeeker.select(records, request(Position.LATEST)).stream()
                        .map(ConsumerRecord::timestamp).collect(Collectors.toList()));
        // the oldest first
        Assertions.assertEquals(Arrays.asList(1000L, 1005L, 1010L, 1015L, 1020L),
                KafkaMessagePeeker.select(records, request(Position.EARLIEST)).stream()
                        .map(ConsumerRecord::timestamp).collect(Collectors.toList()));
        // one partition: by offset
        Assertions.assertEquals(Arrays.asList(95L, 96L, 97L),
                KafkaMessagePeeker.select(records.subList(0, 3), request(Position.OFFSET)).stream()
                        .map(ConsumerRecord::offset).collect(Collectors.toList()));
    }

    @Test
    public void testAMessage() {
        PeekedMessage json = KafkaMessagePeeker.message(record(0, 7, 1730851200000L,
                "{\"order\":12,\"email\":\"alice@example.com\",\"payload\":{\"amount\":1.5}}"));
        Assertions.assertEquals("json", json.format());
        Assertions.assertEquals(7, json.offset());
        Assertions.assertEquals("CreateTime", json.timestampType());
        Assertions.assertEquals("k", json.key());
        Assertions.assertEquals("abc", json.headers().get("trace"));
        Assertions.assertFalse(json.truncated());
        // the personal data is masked, the structure is kept
        Assertions.assertFalse(json.value().contains("alice@example.com"), json.value());
        Assertions.assertTrue(json.value().contains("\"payload\""), json.value());

        PeekedMessage text = KafkaMessagePeeker.message(record(0, 8, 1L, "plain line"));
        Assertions.assertEquals("text", text.format());
        Assertions.assertEquals("plain line", text.value());

        PeekedMessage tombstone = KafkaMessagePeeker.message(record(0, 9, 1L, null));
        Assertions.assertNull(tombstone.value());
        Assertions.assertEquals(0, tombstone.valueBytes());

        byte[] binary = new byte[100];
        for (int i = 0; i < binary.length; i++) {
            binary[i] = (byte) (0xC0 + (i % 2));
        }
        ConsumerRecord<byte[], byte[]> avro = new ConsumerRecord<>("orders", 0, 10, 1L, TimestampType.LOG_APPEND_TIME,
                0, binary.length, null, binary, new RecordHeaders(), Optional.empty());
        PeekedMessage bytes = KafkaMessagePeeker.message(avro);
        Assertions.assertEquals("binary", bytes.format());
        Assertions.assertEquals(100, bytes.valueBytes());
        Assertions.assertTrue(bytes.truncated());
        Assertions.assertEquals(KafkaMessagePeeker.BINARY_PREVIEW_BYTES, bytes.value().split(" ").length);
        Assertions.assertEquals("LogAppendTime", bytes.timestampType());

        String large = "{\"text\":\"" + "x".repeat(KafkaMessagePeeker.MAX_PEEK_CHARS) + "\"}";
        PeekedMessage cut = KafkaMessagePeeker.message(record(0, 11, 1L, large));
        Assertions.assertTrue(cut.truncated());
        Assertions.assertEquals(KafkaMessagePeeker.MAX_PEEK_CHARS, cut.value().length());
    }

    @Test
    public void testTheFieldsOfTheMessages() {
        List<PeekedMessage> messages = Arrays.asList(
                KafkaMessagePeeker.message(record(0, 1, 1L, "{\"id\":1,\"ts\":1730851200000,\"name\":\"a\"}")),
                KafkaMessagePeeker.message(record(0, 2, 2L, "{\"id\":2,\"ts\":1730851200001}")),
                KafkaMessagePeeker.message(record(0, 3, 3L, "not json")));
        Map<String, DescribedField> fields = KafkaMessagePeeker.fields(messages).stream()
                .collect(Collectors.toMap(DescribedField::name, field -> field));
        Assertions.assertEquals("int", fields.get("id").type());
        Assertions.assertEquals("looks like epoch milliseconds", fields.get("ts").note());
        Assertions.assertTrue(fields.get("name").nullable(), "missing in a message");
        Assertions.assertTrue(KafkaMessagePeeker.fields(messages.subList(2, 3)).isEmpty());
    }
}
