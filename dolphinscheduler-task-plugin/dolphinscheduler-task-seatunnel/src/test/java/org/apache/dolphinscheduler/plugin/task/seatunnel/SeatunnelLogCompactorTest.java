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

package org.apache.dolphinscheduler.plugin.task.seatunnel;

import java.io.File;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.FileAppender;

public class SeatunnelLogCompactorTest {

    private static final String STREAMING = "env {\n  job.mode = \"STREAMING\"\n}";

    @TempDir
    Path dir;

    private static String line(int i) {
        return String.format("2026-10-24 10:%02d:%02d.000 INFO  -  -> Read Count So Far         : %19d", i / 60 % 60,
                i % 60, i);
    }

    private File write(int lines) throws Exception {
        File file = dir.resolve("task.log").toFile();
        StringBuilder text = new StringBuilder();
        for (int i = 0; i < lines; i++) {
            text.append(line(i)).append('\n');
        }
        Files.write(file.toPath(), text.toString().getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private static List<String> read(File file) throws Exception {
        return Files.readAllLines(file.toPath(), StandardCharsets.UTF_8);
    }

    @Test
    public void testKeepTheBeginningAndTheEnd() throws Exception {
        File file = write(1000);
        // a line is 87 bytes: about 86KB
        SeatunnelLogCompactor compactor = new SeatunnelLogCompactor(file, 40 * 1024, 4 * 1024, 16 * 1024, null);
        Assertions.assertTrue(compactor.compact());

        List<String> lines = read(file);
        Assertions.assertTrue(file.length() <= 21 * 1024, String.valueOf(file.length()));
        int marker = indexOfMarker(lines);
        Assertions.assertTrue(marker > 0);
        for (int i = 0; i < marker; i++) {
            Assertions.assertEquals(line(i), lines.get(i));
        }
        int kept = lines.size() - marker - 1;
        for (int i = 0; i < kept; i++) {
            Assertions.assertEquals(line(1000 - kept + i), lines.get(marker + 1 + i));
        }
        long omitted = 1000 - marker - kept;
        Assertions.assertEquals(omitted, compactor.getOmittedLines());
        Assertions.assertEquals(String.format("%s%d 行日志（%s ~ %s），流作业只保留开头和最近的日志 ......",
                SeatunnelLogCompactor.MARKER, omitted, line(marker).substring(0, 19),
                line(999 - kept).substring(0, 19)), lines.get(marker));

        // smaller than the limit: nothing to do
        Assertions.assertFalse(compactor.compact());

        // a second time: the same beginning, the omitted lines add up, the first omitted time stays
        try (OutputStream out = new FileOutputStream(file, true)) {
            for (int i = 1000; i < 1300; i++) {
                out.write((line(i) + "\n").getBytes(StandardCharsets.UTF_8));
            }
        }
        Assertions.assertTrue(compactor.compact());
        List<String> again = read(file);
        Assertions.assertEquals(marker, indexOfMarker(again));
        Assertions.assertEquals(lines.subList(0, marker), again.subList(0, marker));
        Assertions.assertEquals(line(1299), again.get(again.size() - 1));
        int keptAgain = again.size() - marker - 1;
        Assertions.assertEquals(1300 - marker - keptAgain, compactor.getOmittedLines());
        Assertions.assertTrue(again.get(marker).contains("（" + line(marker).substring(0, 19) + " ~ "),
                again.get(marker));
        Assertions.assertEquals(1, again.stream().filter(l -> l.startsWith(SeatunnelLogCompactor.MARKER)).count());
    }

    @Test
    public void testNoLineIsLostWhileTheLogIsWritten() throws Exception {
        File file = write(2000);
        // like the task log appender: append mode, one flushed line at a time, under the lock of the appender
        ReentrantLock appenderLock = new ReentrantLock();
        SeatunnelLogCompactor compactor =
                new SeatunnelLogCompactor(file, 60 * 1024, 4 * 1024, 30 * 1024, () -> appenderLock);
        AtomicBoolean done = new AtomicBoolean();
        Thread writer = new Thread(() -> {
            try (OutputStream out = new FileOutputStream(file, true)) {
                for (int i = 2000; i < 20000; i++) {
                    appenderLock.lock();
                    try {
                        out.write((line(i) + "\n").getBytes(StandardCharsets.UTF_8));
                        out.flush();
                    } finally {
                        appenderLock.unlock();
                    }
                }
            } catch (Exception e) {
                throw new IllegalStateException(e);
            } finally {
                done.set(true);
            }
        });
        writer.start();
        int compactions = 0;
        while (!done.get()) {
            if (compactor.compact()) {
                compactions++;
            }
        }
        writer.join();
        Assertions.assertTrue(compactions > 1, String.valueOf(compactions));

        List<String> lines = read(file);
        int marker = indexOfMarker(lines);
        List<String> tail = lines.subList(marker + 1, lines.size());
        int first = Integer.parseInt(tail.get(0).substring(tail.get(0).lastIndexOf(' ') + 1));
        for (int i = 0; i < tail.size(); i++) {
            Assertions.assertEquals(line(first + i), tail.get(i), "line " + i + " after the marker");
        }
        Assertions.assertEquals(line(19999), tail.get(tail.size() - 1));
        Assertions.assertEquals(20000, marker + compactor.getOmittedLines() + tail.size());
    }

    @Test
    public void testTheLockOfTheTaskLogAppender() throws Exception {
        File file = dir.resolve("appender.log").toFile();
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        FileAppender<ILoggingEvent> appender = new FileAppender<>();
        appender.setContext(context);
        appender.setName("compactor-test");
        appender.setFile(file.getPath());
        PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setContext(context);
        encoder.setPattern("%message%n");
        encoder.start();
        appender.setEncoder(encoder);
        appender.start();
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.addAppender(appender);
        try {
            Lock lock = SeatunnelLogCompactor.appenderLock(file);
            Assertions.assertNotNull(lock);
            Assertions.assertTrue(lock.tryLock());
            lock.unlock();
            Assertions.assertNull(SeatunnelLogCompactor.appenderLock(dir.resolve("other.log").toFile()));
        } finally {
            root.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    public void testOnlyStreamingJobs() {
        String path = dir.resolve("task.log").toString();
        Assertions.assertNotNull(SeatunnelLogCompactor.of(path, STREAMING, null, null, null));
        Assertions.assertNotNull(SeatunnelLogCompactor.of(path, "{\"env\":{\"job.mode\":\"streaming\"}}", "", "", ""));
        Assertions.assertNull(SeatunnelLogCompactor.of(path, "env {\n  job.mode = \"BATCH\"\n}", null, null, null));
        Assertions.assertNull(SeatunnelLogCompactor.of(path, STREAMING, "0", null, null));
        Assertions.assertNull(SeatunnelLogCompactor.of(null, STREAMING, null, null, null));
        // the head and the tail do not fit the limit: the defaults
        Assertions.assertNotNull(SeatunnelLogCompactor.of(path, STREAMING, "100", "60", "60"));
    }

    private static int indexOfMarker(List<String> lines) {
        List<Integer> markers = java.util.stream.IntStream.range(0, lines.size())
                .filter(i -> lines.get(i).startsWith(SeatunnelLogCompactor.MARKER))
                .boxed()
                .collect(Collectors.toList());
        Assertions.assertEquals(1, markers.size(), "one omitted line");
        return markers.get(0);
    }
}
