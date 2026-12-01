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
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.sift.MDCBasedDiscriminator;
import ch.qos.logback.classic.sift.SiftingAppender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.FileAppender;

/**
 * The compactor with the logging of the worker: the task logs are written by the file appenders of a
 * {@code SiftingAppender}, which holds its own lock (the monitor of {@code AppenderBase.doAppend}) while it waits for
 * the lock of the file appender. The compactor holds the lock of the file appender: it must not log meanwhile, else
 * the two threads wait for each other and every log line of the worker stops (the RPC handlers of the worker log
 * before they answer, the dispatches of the master time out).
 */
public class SeatunnelLogCompactorDeadlockTest {

    private static final String KEY = "taskInstanceLogFullPath";

    @TempDir
    Path dir;

    private LoggerContext context;

    private Logger root;

    private SiftingAppender sifting;

    /** the appenders of the root logger before the test, e.g. the console */
    private final List<Appender<ILoggingEvent>> previous = new ArrayList<>();

    private Level previousLevel;

    /** the logger of the task logs, as the output of the SeaTunnel client */
    private final org.slf4j.Logger taskLogger = LoggerFactory.getLogger("TaskLogLogger-SEATUNNEL");

    @BeforeEach
    void setUp() {
        context = (LoggerContext) LoggerFactory.getILoggerFactory();
        root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        previousLevel = root.getLevel();
        for (Iterator<Appender<ILoggingEvent>> it = root.iteratorForAppenders(); it.hasNext();) {
            previous.add(it.next());
        }
        previous.forEach(root::detachAppender);
        root.setLevel(Level.INFO);

        // like the worker: a file per task log, the other lines in the log of the worker
        MDCBasedDiscriminator discriminator = new MDCBasedDiscriminator();
        discriminator.setContext(context);
        discriminator.setKey(KEY);
        discriminator.setDefaultValue(dir.resolve("worker.log").toString());
        discriminator.start();
        sifting = new SiftingAppender();
        sifting.setContext(context);
        sifting.setName("TASKLOGFILE");
        sifting.setDiscriminator(discriminator);
        sifting.setAppenderFactory((ctx, path) -> {
            FileAppender<ILoggingEvent> file = new FileAppender<>();
            file.setContext(ctx);
            file.setName("file-" + path);
            file.setFile(path);
            file.setAppend(true);
            PatternLayoutEncoder encoder = new PatternLayoutEncoder();
            encoder.setContext(ctx);
            encoder.setPattern("%message%n");
            encoder.start();
            file.setEncoder(encoder);
            file.start();
            return file;
        });
        sifting.start();
        root.addAppender(sifting);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        root.detachAppender(sifting);
        // stopping a file appender takes its lock: a deadlocked compactor holds it forever
        Thread stopping = new Thread(sifting::stop, "stop-the-appenders");
        stopping.setDaemon(true);
        stopping.start();
        stopping.join(5_000);
        previous.forEach(root::addAppender);
        root.setLevel(previousLevel);
        MDC.remove(KEY);
    }

    private static String line(int i) {
        return String.format("2026-10-24 10:%02d:%02d.000 INFO  -  -> Read Count So Far         : %19d", i / 60 % 60,
                i % 60, i);
    }

    /**
     * Writes the lines to the task log through the logger, as the worker does
     */
    private void log(File taskLog, int from, int to) {
        MDC.put(KEY, taskLog.getPath());
        try {
            for (int i = from; i < to; i++) {
                taskLogger.info(line(i));
            }
        } finally {
            MDC.remove(KEY);
        }
    }

    private File workerLog() {
        return dir.resolve("worker.log").toFile();
    }

    private static List<String> read(File file) throws Exception {
        return Files.readAllLines(file.toPath(), StandardCharsets.UTF_8);
    }

    private static void awaitBlockedOrEnded(Thread thread, long millis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + millis;
        while (System.currentTimeMillis() < deadline) {
            Thread.State state = thread.getState();
            if (state == Thread.State.BLOCKED || state == Thread.State.TERMINATED) {
                return;
            }
            Thread.sleep(5);
        }
        Assertions.fail("the compactor neither ended nor waited: " + thread.getState());
    }

    private static String deadlocks() {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long[] ids = threads.findDeadlockedThreads();
        if (ids == null) {
            return null;
        }
        StringBuilder text = new StringBuilder();
        for (ThreadInfo info : threads.getThreadInfo(ids, true, true)) {
            text.append(info);
        }
        return text.toString();
    }

    /**
     * The interleaving of the deadlock found on a worker, step by step: a thread writing a task log holds the lock
     * of the {@code SiftingAppender} and then needs the lock of the file appender, which the compactor holds.
     */
    @Test
    public void testTheLockOfTheFileIsFreeWhenTheCompactorLogs() {
        // in another thread: a deadlocked test is given up, it does not hang the build
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(60),
                this::runTheLockOfTheFileIsFreeWhenTheCompactorLogs);
    }

    private void runTheLockOfTheFileIsFreeWhenTheCompactorLogs() throws Exception {
        File taskLog = dir.resolve("201.log").toFile();
        log(taskLog, 0, 1000);
        Lock appenderLock = SeatunnelLogCompactor.appenderLock(taskLog);
        Assertions.assertTrue(appenderLock instanceof ReentrantLock, String.valueOf(appenderLock));
        ReentrantLock fileLock = (ReentrantLock) appenderLock;
        SeatunnelLogCompactor compactor = new SeatunnelLogCompactor(taskLog, 40 * 1024, 4 * 1024, 16 * 1024,
                () -> SeatunnelLogCompactor.appenderLock(taskLog));

        AtomicBoolean compacted = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread compacting = new Thread(() -> {
            try {
                compacted.set(compactor.compact());
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "SeatunnelLogCompactor-201.log");
        // a deadlocked thread must not keep the test JVM alive
        compacting.setDaemon(true);

        boolean fileLockFree;
        // what the thread writing a task log holds (AppenderBase.doAppend is synchronized)
        synchronized (sifting) {
            compacting.start();
            // the compactor waits for the lock of the SiftingAppender to log, or it is done
            awaitBlockedOrEnded(compacting, 10_000);
            // what the thread writing a task log takes next: free unless the compactor logs under it
            fileLockFree = fileLock.tryLock(5, TimeUnit.SECONDS);
            if (fileLockFree) {
                fileLock.unlock();
            }
        }
        compacting.join(10_000);

        Assertions.assertTrue(fileLockFree,
                "the compactor logs while it holds the lock of the file appender: it deadlocks with the task logs");
        Assertions.assertFalse(compacting.isAlive());
        Assertions.assertNull(failure.get());
        Assertions.assertTrue(compacted.get());
        Assertions.assertFalse(fileLock.isLocked());
        // the compaction is told in the log of the worker, the task log is compacted
        Assertions.assertTrue(read(workerLog()).stream().anyMatch(l -> l.startsWith("Compacted the task log")),
                String.valueOf(read(workerLog())));
        Assertions.assertEquals(1,
                read(taskLog).stream().filter(l -> l.startsWith(SeatunnelLogCompactor.MARKER)).count());
    }

    /**
     * The task log written by the logger, the log of the worker by other threads, compacted again and again: no
     * deadlock, no lost line
     */
    @Test
    public void testNoDeadlockWhileTheLogsAreWritten() {
        // in another thread: a deadlocked test is given up, it does not hang the build
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(120), this::runNoDeadlockWhileTheLogsAreWritten);
    }

    private void runNoDeadlockWhileTheLogsAreWritten() throws Exception {
        File taskLog = dir.resolve("202.log").toFile();
        log(taskLog, 0, 2000);
        SeatunnelLogCompactor compactor = new SeatunnelLogCompactor(taskLog, 60 * 1024, 4 * 1024, 30 * 1024,
                () -> SeatunnelLogCompactor.appenderLock(taskLog));
        int total = 20_000;
        AtomicBoolean done = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                log(taskLog, 2000, total);
            } catch (Throwable e) {
                failure.set(e);
            } finally {
                done.set(true);
            }
        }, "ResolveOutputLog-thread-202");
        // e.g. the RPC handlers of the worker
        org.slf4j.Logger workerLogger = LoggerFactory.getLogger("WorkerRpcServer");
        Thread others = new Thread(() -> {
            while (!done.get()) {
                workerLogger.info("Receive TaskExecutorDispatchRequest");
            }
        }, "WorkerRpcServer-methodInvoker-0");
        AtomicInteger compactions = new AtomicInteger();
        Thread compacting = new Thread(() -> {
            try {
                while (!done.get()) {
                    if (compactor.compact()) {
                        compactions.incrementAndGet();
                    }
                }
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "SeatunnelLogCompactor-202.log");
        // a deadlocked thread must not keep the test JVM alive
        writer.setDaemon(true);
        others.setDaemon(true);
        compacting.setDaemon(true);
        writer.start();
        others.start();
        compacting.start();

        long deadline = System.currentTimeMillis() + 90_000;
        String deadlock = null;
        while ((writer.isAlive() || compacting.isAlive() || others.isAlive())
                && System.currentTimeMillis() < deadline) {
            deadlock = deadlocks();
            if (deadlock != null) {
                break;
            }
            writer.join(200);
        }
        Assertions.assertNull(deadlock, "deadlock:\n" + deadlock);
        compacting.join(10_000);
        others.join(10_000);
        Assertions.assertFalse(writer.isAlive() || compacting.isAlive() || others.isAlive(), "a thread is stuck");
        Assertions.assertNull(failure.get());
        Assertions.assertTrue(compactions.get() > 0, String.valueOf(compactions.get()));

        // the kept lines follow each other up to the last one
        List<String> lines = read(taskLog);
        int marker = -1;
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).startsWith(SeatunnelLogCompactor.MARKER)) {
                marker = i;
            }
        }
        Assertions.assertTrue(marker > 0);
        List<String> tail = lines.subList(marker + 1, lines.size());
        int first = Integer.parseInt(tail.get(0).substring(tail.get(0).lastIndexOf(' ') + 1));
        for (int i = 0; i < tail.size(); i++) {
            Assertions.assertEquals(line(first + i), tail.get(i), "line " + i + " after the marker");
        }
        Assertions.assertEquals(line(total - 1), tail.get(tail.size() - 1));
        Assertions.assertEquals(total, marker + compactor.getOmittedLines() + tail.size());
    }

    /**
     * The compactor of a streaming task as the task starts it: the lock of the appender found by the path, compacted
     * in the background while the task log is written
     */
    @Test
    public void testTheScheduledCompactor() {
        // in another thread: a deadlocked test is given up, it does not hang the build
        Assertions.assertTimeoutPreemptively(Duration.ofSeconds(120), this::runTheScheduledCompactor);
    }

    private void runTheScheduledCompactor() throws Exception {
        File taskLog = dir.resolve("203.log").toFile();
        log(taskLog, 0, 100);
        SeatunnelLogCompactor compactor = SeatunnelLogCompactor.of(taskLog.getPath(),
                "env {\n  job.mode = \"STREAMING\"\n}", "64", "4", "32");
        Assertions.assertNotNull(compactor);
        compactor.setQuiet(1, 1);
        compactor.start(20);
        try {
            long deadline = System.currentTimeMillis() + 60_000;
            int i = 100;
            while (compactor.getOmittedLines() == 0 && System.currentTimeMillis() < deadline) {
                log(taskLog, i, i + 500);
                i += 500;
                String deadlock = deadlocks();
                Assertions.assertNull(deadlock, "deadlock:\n" + deadlock);
            }
            Assertions.assertTrue(compactor.getOmittedLines() > 0, "not compacted");
        } finally {
            compactor.close();
        }
        // the compactions are told in the log of the worker
        long deadline = System.currentTimeMillis() + 10_000;
        while (read(workerLog()).stream().noneMatch(l -> l.startsWith("Compacted the task log"))
                && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        Assertions.assertTrue(read(workerLog()).stream().anyMatch(l -> l.startsWith("Compacted the task log")));
    }
}
