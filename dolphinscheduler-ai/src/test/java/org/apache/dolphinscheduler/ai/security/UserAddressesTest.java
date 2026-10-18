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

package org.apache.dolphinscheduler.ai.security;

import java.util.Set;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class UserAddressesTest {

    @Test
    public void testAddressRightAfterAWord() {
        Assertions.assertEquals(Set.of("api.open-meteo.com"),
                UserAddresses.hostNames("把我将https://api.open-meteo.com/v1/forecast的北京天气的数据接入至tacnode中"));
        Assertions.assertEquals(Set.of("api.open-meteo.com:443"),
                UserAddresses.httpKeys("abchttps://api.open-meteo.com/v1/forecast"));
        Assertions.assertEquals(Set.of("stream.example.com:9443"),
                UserAddresses.httpKeys("订阅将wss://stream.example.com:9443/ws的行情"));
        Assertions.assertEquals(Set.of("feed.example.com:80"), UserAddresses.httpKeys("推送ws://feed.example.com/x"));
    }

    @Test
    public void testFullWidthAndWithoutScheme() {
        Assertions.assertEquals(Set.of("stream.example.com:443"),
                UserAddresses.httpKeys("地址是 ｗｓｓ：／／stream.example.com／ws"));
        Assertions.assertEquals(Set.of("h.example.com:8443"),
                UserAddresses.httpKeys("接口：https://h.example.com：8443/v1"));
        Assertions.assertEquals(Set.of("api.open-meteo.com:80", "api.open-meteo.com:443"),
                UserAddresses.httpKeys("接口api.open-meteo.com/v1/forecast北京天气"));
        // The end of a sentence is not part of the host
        Assertions.assertEquals(Set.of("api.example.com"), UserAddresses.hostNames("调用 api.example.com."));
    }

    @Test
    public void testOtherForms() {
        Set<UserAddresses.Address> addresses = UserAddresses.extract("PG 是 jdbc:postgresql://10.0.0.5:5432/dw，"
                + "kafka 在 broker-1:9092 和 kafka2.example.com:9093，IPv6 http://[fd00::1]:8080/a，"
                + "以及 192.168.1.20，时间 10:30，表 public.orders_sink，邮箱 a@mail.example.com");
        Assertions.assertTrue(addresses.contains(new UserAddresses.Address("jdbc", "10.0.0.5", 5432)), addresses
                .toString());
        Assertions.assertTrue(addresses.contains(new UserAddresses.Address(null, "broker-1", 9092)));
        Assertions.assertTrue(addresses.contains(new UserAddresses.Address(null, "kafka2.example.com", 9093)));
        Assertions.assertTrue(addresses.contains(new UserAddresses.Address("http", "[fd00::1]", 8080)));
        Assertions.assertTrue(addresses.contains(new UserAddresses.Address(null, "192.168.1.20", null)));
        Set<String> hosts = UserAddresses.hostNames(addresses.stream().map(Object::toString).toArray(String[]::new));
        Assertions.assertFalse(UserAddresses.hostNames("时间 10:30").contains("10"));
        Assertions.assertFalse(UserAddresses.hostNames("表 public.orders_sink").stream()
                .anyMatch(host -> host.startsWith("public.orders")));
        Assertions.assertFalse(UserAddresses.hostNames("邮箱 a@mail.example.com").contains("a@mail.example.com"));
        Assertions.assertNotNull(hosts);
        // The URL is read once, its parts are not read again as other addresses
        Assertions.assertEquals(Set.of("api.example.com:443"),
                UserAddresses.httpKeys("https://api.example.com/v1?host=x"));
    }
}
