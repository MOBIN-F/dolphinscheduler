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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class KafkaConsumerGroupsTest {

    @Test
    public void testGroupOfTheTask() {
        // the prefix, the topic and the task: stable, its own, and it tells what it reads
        Assertions.assertEquals("cg-sn-datalake-mt4_trade_record-ds187463597494240",
                KafkaConsumerGroups.ofTask("cg-sn-datalake-", 187463597494240L, "mt4_trade_record"));
        Assertions.assertEquals("team-a-orders-ds7", KafkaConsumerGroups.ofTask("team-a", 7L, "orders"));
        Assertions.assertEquals("ds_seatunnel_mt4_trade_record_7",
                KafkaConsumerGroups.ofTask("", 7L, "MT4_trade_record"));
        // the characters which are not in a topic name
        Assertions.assertEquals("team-a-a_b-ds7", KafkaConsumerGroups.ofTask("team-a", 7L, "a b"));
        // no topic: the former name
        Assertions.assertEquals("team-a-ds-7", KafkaConsumerGroups.ofTask("team-a", 7L, null));
        Assertions.assertEquals("ds_seatunnel_7", KafkaConsumerGroups.ofTask("", 7L));
        Assertions.assertTrue(KafkaConsumerGroups.isValid("cg-sn-datalake-",
                KafkaConsumerGroups.ofTask("cg-sn-datalake-", 1L, "t")));
    }
}
