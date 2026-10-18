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

import java.text.Normalizer;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The addresses the user wrote in the messages or the script: URLs of any scheme ({@code https://}, {@code wss://},
 * {@code jdbc:mysql://}...), {@code host:port}, IP addresses and domain names. The text is normalized first (NFKC),
 * so that the full-width characters such as {@code ：／} are read, and an address may follow a Chinese character
 * directly, e.g. {@code 将https://api.example.com}.
 */
public final class UserAddresses {

    /**
     * Not preceded by an ASCII letter or digit, unlike {@code \b} which also treats the Chinese characters as word
     * characters.
     */
    private static final String START = "(?<![A-Za-z0-9+.\\-])";
    private static final String HOST = "(\\[[0-9A-Fa-f:.]+]|[A-Za-z0-9](?:[A-Za-z0-9.\\-]*[A-Za-z0-9])?)";
    private static final Pattern URL = Pattern.compile("(?i)" + START + "([a-z][a-z0-9+.\\-]*)(?::[a-z][a-z0-9+.\\-]*)*"
            + "://(?:[^\\s/?#@\"'`<>]*@)?" + HOST + "(?::(\\d{1,5}))?");
    private static final Pattern HOST_PORT = Pattern.compile("(?i)" + START + HOST + ":(\\d{1,5})(?![0-9])");
    private static final Pattern DOMAIN = Pattern.compile(
            "(?i)(?<![A-Za-z0-9.@_\\-])((?:[a-z0-9-]+\\.)+[a-z][a-z0-9-]*)(?![A-Za-z0-9_\\-])");
    private static final Pattern IPV4 = Pattern.compile("(?<![0-9.])(\\d{1,3}(?:\\.\\d{1,3}){3})(?![0-9])");

    private UserAddresses() {
    }

    /**
     * An address: the host, lower case (an IPv6 address in brackets), and the port, null when not written.
     *
     * @param scheme the scheme of the URL, e.g. https, null when the address has none
     */
    public record Address(String scheme, String host, Integer port) {

        /**
         * @return the {@code host:port} the HTTP tool may call: the written port, or the default ports of the
         *         scheme, 80 and 443 for an address without scheme
         */
        Set<String> httpKeys() {
            Set<String> keys = new LinkedHashSet<>();
            if (port != null) {
                keys.add(host + ":" + port);
            } else if (scheme == null) {
                keys.add(host + ":80");
                keys.add(host + ":443");
            } else if (scheme.equals("http") || scheme.equals("ws")) {
                keys.add(host + ":80");
            } else if (scheme.equals("https") || scheme.equals("wss")) {
                keys.add(host + ":443");
            }
            return keys;
        }

        /**
         * @return the host without the brackets of an IPv6 address
         */
        public String hostName() {
            return host.replaceAll("^\\[|]$", "");
        }
    }

    public static Set<Address> extract(String... texts) {
        Set<Address> addresses = new LinkedHashSet<>();
        for (String text : texts) {
            if (text == null || text.isEmpty()) {
                continue;
            }
            StringBuilder rest = new StringBuilder(Normalizer.normalize(text, Normalizer.Form.NFKC));
            // The URLs first, then they are blanked so that their parts are not read again
            Matcher url = URL.matcher(rest);
            while (url.find()) {
                add(addresses, scheme(url.group(1)), url.group(2), url.group(3));
                blank(rest, url.start(), url.end());
            }
            Matcher hostPort = HOST_PORT.matcher(rest);
            while (hostPort.find()) {
                // e.g. kafka-1:9092 or 10.0.0.5:3306, not a time such as 10:30
                if (hostPort.group(1).matches(".*[A-Za-z.\\[].*")) {
                    add(addresses, null, hostPort.group(1), hostPort.group(2));
                    blank(rest, hostPort.start(), hostPort.end());
                }
            }
            Matcher ip = IPV4.matcher(rest);
            while (ip.find()) {
                add(addresses, null, ip.group(1), null);
                blank(rest, ip.start(), ip.end());
            }
            Matcher domain = DOMAIN.matcher(rest);
            while (domain.find()) {
                add(addresses, null, domain.group(1), null);
            }
        }
        return addresses;
    }

    /**
     * @return the host names, lower case, without the brackets of an IPv6 address
     */
    public static Set<String> hostNames(String... texts) {
        Set<String> hosts = new LinkedHashSet<>();
        extract(texts).forEach(address -> hosts.add(address.hostName()));
        return hosts;
    }

    /**
     * @return the {@code host:port} the HTTP tool may call, see {@link Address#httpKeys()}
     */
    public static Set<String> httpKeys(String... texts) {
        Set<String> keys = new LinkedHashSet<>();
        extract(texts).forEach(address -> keys.addAll(address.httpKeys()));
        return keys;
    }

    /**
     * @return the scheme, e.g. https of {@code abchttps} when the URL follows a word directly
     */
    private static String scheme(String scheme) {
        String lower = scheme.toLowerCase(Locale.ROOT);
        for (String known : new String[]{"https", "http", "wss", "ws"}) {
            if (lower.endsWith(known) && !(known.equals("ws") && lower.endsWith("wss"))) {
                return known;
            }
        }
        return lower;
    }

    private static void add(Set<Address> addresses, String scheme, String host, String port) {
        String name = host.toLowerCase(Locale.ROOT).replaceAll("\\.+$", "");
        if (name.isEmpty()) {
            return;
        }
        Integer number = port == null ? null : Integer.valueOf(port);
        if (number != null && (number < 1 || number > 65535)) {
            return;
        }
        addresses.add(new Address(scheme, name, number));
    }

    private static void blank(StringBuilder text, int start, int end) {
        for (int i = start; i < end; i++) {
            text.setCharAt(i, ' ');
        }
    }
}
