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
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import lombok.extern.slf4j.Slf4j;

import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.sift.SiftingAppender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.FileAppender;
import ch.qos.logback.core.OutputStreamAppender;

/**
 * Keeps the task log of a streaming job small enough for the log viewer of the UI, which renders every line: when it
 * is larger than the limit, the middle is replaced by one line that tells how many lines were omitted. The beginning
 * (command, config, job id) and the recent lines are kept, nothing is written less often.
 * <p>
 * The file is changed in place, never renamed: the task log appender keeps appending to it (O_APPEND). The lock of
 * the appender is held while the file is compacted, so that no line is written meanwhile.
 * <p>
 * <b>Nothing is logged while the lock of the appender is held.</b> Logback takes the lock of the
 * {@code SiftingAppender} of the worker (the monitor of {@code AppenderBase.doAppend}) and then the lock of the file
 * appender; a log line written under the lock of the file appender takes them in the other order and deadlocks with
 * any thread writing a task log, which stops every log line of the worker, including its RPC handlers.
 */
@Slf4j
public class SeatunnelLogCompactor implements AutoCloseable {

    public static final long DEFAULT_MAX_KB = 3072;

    public static final long DEFAULT_HEAD_KB = 256;

    public static final long DEFAULT_TAIL_KB = 1536;

    static final String MARKER = "...... [DolphinScheduler] 已省略 ";

    private static final byte[] MARKER_START = MARKER.getBytes(StandardCharsets.UTF_8);

    private static final Pattern TIME = Pattern.compile("^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}");

    private static final Pattern STREAMING =
            Pattern.compile("(?i)\"?job\\.mode\"?\\s*[=:]\\s*\"?STREAMING\\b");

    /**
     * A line is searched for that far around a cut
     */
    private static final int LINE_SEARCH_BYTES = 64 * 1024;

    private static final int COPY_BUFFER_BYTES = 1024 * 1024;

    private final File file;

    private final long maxBytes;

    private final long headBytes;

    private final long tailBytes;

    private long quietMillis = 1000;

    private int quietTries = 10;

    private ScheduledExecutorService executor;

    /**
     * Where the kept beginning ends, the omitted line follows it; -1 before the first compaction
     */
    private long headEnd = -1;

    private long omittedLines;

    private String firstOmittedTime;

    private String lastOmittedTime;

    /**
     * The lock of the writes to the file, null when they are not known
     */
    private final Supplier<Lock> writeLock;

    public SeatunnelLogCompactor(File file, long maxBytes, long headBytes, long tailBytes,
                                 Supplier<Lock> writeLock) {
        this.file = file;
        this.writeLock = writeLock;
        this.maxBytes = maxBytes;
        this.headBytes = headBytes;
        this.tailBytes = tailBytes;
    }

    /**
     * @param maxKb  the limit, 0 for none
     * @param headKb the kept beginning
     * @param tailKb the kept end
     * @return the compactor of the log, null when the job is not streaming or the limit is 0
     */
    public static SeatunnelLogCompactor of(String logPath, String config, String maxKb, String headKb,
                                           String tailKb) {
        if (logPath == null || !isStreaming(config)) {
            return null;
        }
        long max = kilobytes(maxKb, DEFAULT_MAX_KB);
        long head = kilobytes(headKb, DEFAULT_HEAD_KB);
        long tail = kilobytes(tailKb, DEFAULT_TAIL_KB);
        if (max <= 0) {
            return null;
        }
        if (head + tail >= max) {
            log.warn("SEATUNNEL_TASK_LOG_HEAD_KB + SEATUNNEL_TASK_LOG_TAIL_KB ({} + {}) is not less than "
                    + "SEATUNNEL_TASK_LOG_MAX_KB ({}), the defaults are used", head, tail, max);
            max = DEFAULT_MAX_KB;
            head = DEFAULT_HEAD_KB;
            tail = DEFAULT_TAIL_KB;
        }
        File file = new File(logPath);
        return new SeatunnelLogCompactor(file, max * 1024, head * 1024, tail * 1024, () -> appenderLock(file));
    }

    public static boolean isStreaming(String config) {
        return config != null && STREAMING.matcher(config).find();
    }

    private static long kilobytes(String value, long defaultValue) {
        try {
            return value == null || value.trim().isEmpty() ? defaultValue : Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    public void start(long intervalMillis) {
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "SeatunnelLogCompactor-" + file.getName());
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::compactQuietly, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    private void compactQuietly() {
        try {
            if (file.length() > maxBytes) {
                waitQuiet();
                compact();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Compact the task log {} failed", file, e);
        }
    }

    /**
     * Waits for a moment when nothing is written, e.g. between two job progresses of the client
     */
    private void waitQuiet() throws InterruptedException {
        for (int i = 0; i < quietTries; i++) {
            long length = file.length();
            Thread.sleep(quietMillis);
            if (file.length() == length) {
                return;
            }
        }
    }

    /**
     * @return whether the log was compacted
     */
    public boolean compact() throws IOException {
        Compaction compaction = compactUnderLock();
        if (compaction == null) {
            return false;
        }
        // Logged once the lock of the appender is released, see the class comment
        log.info("Compacted the task log {}: {} -> {} bytes, {} lines omitted, the writes {}", file,
                compaction.before, compaction.after, compaction.omittedLines,
                compaction.locked ? "waited" : "went on");
        return true;
    }

    /**
     * The result of a compaction, logged after the lock of the appender is released
     */
    static final class Compaction {

        final long before;

        final long after;

        final long omittedLines;

        final boolean locked;

        Compaction(long before, long after, long omittedLines, boolean locked) {
            this.before = before;
            this.after = after;
            this.omittedLines = omittedLines;
            this.locked = locked;
        }
    }

    /**
     * Compacts the file under the lock of the appender. Nothing here may log: see the class comment.
     *
     * @return the compaction, null when the log was not compacted
     */
    private synchronized Compaction compactUnderLock() throws IOException {
        Lock lock = writeLock == null ? null : writeLock.get();
        if (lock == null) {
            return compact(false);
        }
        lock.lock();
        try {
            return compact(true);
        } finally {
            lock.unlock();
        }
    }

    /**
     * @param locked whether the writes to the file wait
     * @return the compaction, null when the log was not compacted
     */
    private Compaction compact(boolean locked) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
            long length = raf.length();
            if (length <= maxBytes) {
                return null;
            }
            if (headEnd < 0) {
                headEnd = lineStartAtOrBefore(raf, Math.min(headBytes, length));
            }
            long tailStart = lineStartAtOrAfter(raf, length - tailBytes, length);
            if (tailStart <= headEnd) {
                return null;
            }
            scanOmitted(raf, headEnd, tailStart);
            byte[] marker = String.format("%s%d 行日志（%s ~ %s），流作业只保留开头和最近的日志 ......%n", MARKER,
                    omittedLines, firstOmittedTime == null ? "?" : firstOmittedTime,
                    lastOmittedTime == null ? "?" : lastOmittedTime).getBytes(StandardCharsets.UTF_8);
            if (headEnd + marker.length > tailStart) {
                return null;
            }
            raf.seek(headEnd);
            raf.write(marker);
            long target = headEnd + marker.length;
            long source = tailStart;
            long end = length;
            byte[] buffer = new byte[COPY_BUFFER_BYTES];
            while (true) {
                while (source < end) {
                    int n = (int) Math.min(buffer.length, end - source);
                    raf.seek(source);
                    raf.readFully(buffer, 0, n);
                    raf.seek(target);
                    raf.write(buffer, 0, n);
                    source += n;
                    target += n;
                }
                // the lines appended meanwhile
                long current = raf.length();
                if (current <= end) {
                    break;
                }
                end = current;
            }
            raf.setLength(target);
            return new Compaction(length, target, omittedLines, locked);
        }
    }

    /**
     * Counts the omitted lines and their times, the omitted line of the previous compaction is not counted
     */
    private void scanOmitted(RandomAccessFile raf, long from, long to) throws IOException {
        byte[] buffer = new byte[COPY_BUFFER_BYTES];
        byte[] lineStart = new byte[MARKER_START.length];
        int lineStartLength = 0;
        long position = from;
        raf.seek(from);
        while (position < to) {
            int n = (int) Math.min(buffer.length, to - position);
            raf.readFully(buffer, 0, n);
            for (int i = 0; i < n; i++) {
                byte b = buffer[i];
                if (b == '\n') {
                    endOfLine(lineStart, lineStartLength);
                    lineStartLength = 0;
                } else if (lineStartLength < lineStart.length) {
                    lineStart[lineStartLength++] = b;
                }
            }
            position += n;
        }
    }

    private void endOfLine(byte[] lineStart, int length) {
        if (startsWith(lineStart, length, MARKER_START)) {
            return;
        }
        omittedLines++;
        if (length >= 19) {
            String time = new String(lineStart, 0, 19, StandardCharsets.UTF_8);
            if (TIME.matcher(time).find()) {
                if (firstOmittedTime == null) {
                    firstOmittedTime = time;
                }
                lastOmittedTime = time;
            }
        }
    }

    private static boolean startsWith(byte[] bytes, int length, byte[] prefix) {
        if (length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (bytes[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    /**
     * @return the start of the line that contains the byte before position, 0 when there is none
     */
    private static long lineStartAtOrBefore(RandomAccessFile raf, long position) throws IOException {
        long from = Math.max(0, position - LINE_SEARCH_BYTES);
        byte[] bytes = new byte[(int) (position - from)];
        raf.seek(from);
        raf.readFully(bytes);
        for (int i = bytes.length - 1; i >= 0; i--) {
            if (bytes[i] == '\n') {
                return from + i + 1;
            }
        }
        return 0;
    }

    /**
     * @return the start of the first line that starts at or after position, length when there is none
     */
    private static long lineStartAtOrAfter(RandomAccessFile raf, long position, long length) throws IOException {
        if (position <= 0) {
            return 0;
        }
        long from = position - 1;
        byte[] bytes = new byte[(int) Math.min(LINE_SEARCH_BYTES, length - from)];
        raf.seek(from);
        raf.readFully(bytes);
        for (int i = 0; i < bytes.length; i++) {
            if (bytes[i] == '\n') {
                return from + i + 1;
            }
        }
        return length;
    }

    /**
     * @return the lock of the logback appender that writes the file, null when there is none (yet): the task log is
     * written by a {@code FileAppender} of the {@code SiftingAppender} of the worker
     */
    static Lock appenderLock(File file) {
        try {
            if (!(LoggerFactory.getILoggerFactory() instanceof LoggerContext)) {
                return null;
            }
            LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
            String path = file.getCanonicalPath();
            Iterator<Appender<ILoggingEvent>> appenders =
                    context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).iteratorForAppenders();
            while (appenders.hasNext()) {
                Appender<ILoggingEvent> appender = appenders.next();
                List<Appender<ILoggingEvent>> candidates = new ArrayList<>();
                if (appender instanceof SiftingAppender) {
                    candidates.addAll(((SiftingAppender) appender).getAppenderTracker().allComponents());
                } else {
                    candidates.add(appender);
                }
                for (Appender<ILoggingEvent> candidate : candidates) {
                    if (candidate instanceof FileAppender && ((FileAppender<?>) candidate).getFile() != null
                            && path.equals(new File(((FileAppender<?>) candidate).getFile()).getCanonicalPath())) {
                        Field lock = OutputStreamAppender.class.getDeclaredField("lock");
                        lock.setAccessible(true);
                        return (Lock) lock.get(candidate);
                    }
                }
            }
        } catch (Exception | LinkageError e) {
            log.debug("The appender of {} is not found", file, e);
        }
        return null;
    }

    void setQuiet(long quietMillis, int quietTries) {
        this.quietMillis = quietMillis;
        this.quietTries = quietTries;
    }

    long getOmittedLines() {
        return omittedLines;
    }
}
