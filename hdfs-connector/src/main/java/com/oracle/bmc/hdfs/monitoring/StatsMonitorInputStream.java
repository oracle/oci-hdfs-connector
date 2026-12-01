/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import com.google.common.base.Stopwatch;
import com.oracle.bmc.hdfs.store.VectoredReadStatistics;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.ByteBufferReadable;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.StreamCapabilitiesPolicy;
import org.apache.hadoop.fs.impl.StoreImplementationUtils;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.apache.hadoop.fs.statistics.IOStatisticsSource;
import org.apache.hadoop.fs.statistics.IOStatisticsSupport;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntFunction;

public class StatsMonitorInputStream extends FSInputStream
        implements CanUnbuffer, StreamCapabilities, VectoredReadStatistics, IOStatisticsSource, RangeGetMetricsListener, ByteBufferReadable {

    private static final VectoredReadStatistics NO_NATIVE_VECTORED_STATISTICS =
            new VectoredReadStatistics() {
                @Override public long getVectoredReadOperations() { return 0; }
                @Override public long getVectoredRangesRequested() { return 0; }
                @Override public long getVectoredRangesMerged() { return 0; }
                @Override public long getVectoredBytesDiscarded() { return 0; }
                @Override public long getChangeDetectionViolations() { return 0; }
                @Override public long getVectoredReadExceptions() { return 0; }
            };

    private long totalBytesRead;
    private long ttfb;
    private long totalElapsedTime;
    private FSInputStream sourceStream;
    private volatile boolean firstReadFinished = false;
    private boolean metricEmitted = false;
    private boolean vectoredMetricEmitted = false;
    private OCIMonitorPluginHandler ociMonitorPluginHandler;
    private final RetryMetricsCollector retryMetricsCollector;

    private final Stopwatch sw = Stopwatch.createUnstarted();
    private final Object metricsLock = new Object();
    private final Object vectoredDispatchLock = new Object();
    // Keep only outstanding completions. Capture the original future, because callers may reuse
    // a FileRange after cancellation, and the logical length, because callers may consume buffers.
    private final Map<CompletableFuture<ByteBuffer>, Integer> pendingVectoredReads =
            new IdentityHashMap<>();

    /**
     * To capture kind of accurate TTFB, keep the buffer size to 1MB for the first read.
     */
    private static final int FIRST_BYTE_LATENCY_BUFFER_SIZE = 1 * 1024 * 1024;

    public StatsMonitorInputStream(FSInputStream sourceStream, OCIMonitorPluginHandler ociMonitorPluginHandler,
                                   RetryMetricsCollector retryMetricsCollector) {
        this.sourceStream = sourceStream;
        this.ociMonitorPluginHandler = ociMonitorPluginHandler;
        this.retryMetricsCollector = retryMetricsCollector;
    }

    public int available() throws IOException {
        return sourceStream.available();
    }

    @Override
    public int read() throws IOException {
        triggerStopWatch();
        try {
            int b = sourceStream.read();
            recordStats(b == -1 ? -1 : 1);
            return b;
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    private void triggerStopWatch() {
        synchronized (metricsLock) {
            if (!sw.isRunning()) {
                sw.start();
            }
        }
    }

    private void recordStats(int count) {
        synchronized (metricsLock) {
            if (count > 0) {
                if (!firstReadFinished) {
                    firstReadFinished = true;
                    ttfb = sw.elapsed(TimeUnit.MILLISECONDS);
                }
                totalBytesRead += count;
            }
        }
    }

    private void trackVectoredReads(List<? extends FileRange> ranges) {
        synchronized (metricsLock) {
            if (ociMonitorPluginHandler == null || !ociMonitorPluginHandler.isEnabled()
                    || metricEmitted) {
                return;
            }
            for (FileRange range : ranges) {
                CompletableFuture<ByteBuffer> future = range.getData();
                if (future == null || pendingVectoredReads.containsKey(future)) {
                    continue;
                }
                pendingVectoredReads.put(future, range.getLength());
                future.whenComplete((buffer, failure) -> {
                    synchronized (metricsLock) {
                        Integer length = pendingVectoredReads.remove(future);
                        if (length != null && failure == null && buffer != null) {
                            recordStats(length);
                        }
                    }
                });
            }
        }
    }

    private void reconcileCompletedVectoredReads() {
        // CompletableFuture.get() may return before its dependent callbacks run. Reconcile under
        // the same lock as the callback so close immediately after get still counts exactly once.
        Iterator<Map.Entry<CompletableFuture<ByteBuffer>, Integer>> iterator =
                pendingVectoredReads.entrySet().iterator();
        while (iterator.hasNext()) {
            Map.Entry<CompletableFuture<ByteBuffer>, Integer> entry = iterator.next();
            CompletableFuture<ByteBuffer> future = entry.getKey();
            if (future.isDone()) {
                if (!future.isCompletedExceptionally() && future.getNow(null) != null) {
                    recordStats(entry.getValue());
                }
                iterator.remove();
            }
        }
    }

    @Override
    public void recordRangeGet(
            long elapsedTimeMillis,
            long bytesRead,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }

        double throughput = elapsedTimeMillis > 0
                ? bytesRead / (elapsedTimeMillis / 1000.0)
                : 0.0d;
        ociMonitorPluginHandler.recordStats(
                OCIMetricKeys.RANGE_GET,
                elapsedTimeMillis,
                throughput,
                exception,
                bytesRead,
                retryAttempts,
                retry503Count,
                retry429Count);
    }

    @Override
    public void recordVectoredRangeQueueWait(long elapsedTimeMillis) {
        ociMonitorPluginHandler.recordStats(
                OCIMetricKeys.VECTORED_RANGE_QUEUE_WAIT, elapsedTimeMillis, null, 0, 0, 0);
    }

    @Override
    public void recordVectoredReadRangeLogicalCount(int rangeCount) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }
        recordVectoredValue(OCIMetricKeys.VECTORED_READ_RANGE_LOGICAL_COUNT, rangeCount);
    }

    @Override
    public void recordVectoredRangeGet(
            long elapsedTimeMillis,
            long bytesRead,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }
        double throughput = elapsedTimeMillis > 0
                ? bytesRead / (elapsedTimeMillis / 1000.0)
                : 0.0d;
        ociMonitorPluginHandler.recordStats(
                OCIMetricKeys.VECTORED_RANGE_GET,
                elapsedTimeMillis,
                throughput,
                exception,
                bytesRead,
                retryAttempts,
                retry503Count,
                retry429Count);
    }

    @Override
    public void recordVectoredRangePhaseTimes(
            double getObjectTimeMillis,
            double responseReadTimeMillis,
            double bufferCopyTimeMillis,
            double bufferAllocationTimeMillis,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }
        recordVectoredPhaseTime(
                OCIMetricKeys.VECTORED_GET_OBJECT_TIME,
                getObjectTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
        recordVectoredPhaseTime(
                OCIMetricKeys.VECTORED_RESPONSE_READ_TIME,
                responseReadTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
        recordVectoredPhaseTime(
                OCIMetricKeys.VECTORED_BUFFER_COPY_TIME,
                bufferCopyTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
        recordVectoredPhaseTime(
                OCIMetricKeys.VECTORED_BUFFER_ALLOCATION_TIME,
                bufferAllocationTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
    }

    private void recordVectoredPhaseTime(
            String key,
            double elapsedTimeMillis,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {
        ociMonitorPluginHandler.recordStats(
                key,
                elapsedTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
    }

    @Override
    public void recordVectoredRequestSigningTime(
            double elapsedTimeMillis,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }
        recordVectoredPhaseTime(
                OCIMetricKeys.VECTORED_REQUEST_SIGNING_TIME,
                elapsedTimeMillis,
                exception,
                retryAttempts,
                retry503Count,
                retry429Count);
    }

    @Override
    public void recordVectoredBatchReadyTime(long elapsedTimeMillis, Exception exception) {
        ociMonitorPluginHandler.recordStats(
                OCIMetricKeys.VECTORED_BATCH_READY_TIME, elapsedTimeMillis, exception, 0, 0, 0);
    }

    @Override
    public void recordVectoredBatchStats(
            long logicalRanges,
            long physicalReads,
            long mergedRanges,
            long logicalBytes,
            long physicalBytes,
            long gapBytes,
            long wireAttempts,
            long rejectedExecutions,
            long cancelledReads,
            long etagViolations,
            int activeRequests,
            int pendingRequests,
            int pendingHighWaterMark,
            long activeBytes) {
        if (!ociMonitorPluginHandler.isEnabled()) {
            return;
        }
        recordVectoredValue(OCIMetricKeys.VECTORED_READ_RANGE_LOGICAL_COUNT, logicalRanges);
        recordVectoredValue(OCIMetricKeys.VECTORED_PHYSICAL_READ_COUNT, physicalReads);
        recordVectoredValue(OCIMetricKeys.VECTORED_MERGED_RANGE_COUNT, mergedRanges);
        recordVectoredValue(OCIMetricKeys.VECTORED_LOGICAL_BYTES, logicalBytes);
        recordVectoredValue(OCIMetricKeys.VECTORED_PHYSICAL_BYTES, physicalBytes);
        recordVectoredValue(OCIMetricKeys.VECTORED_GAP_BYTES, gapBytes);
        recordVectoredValue(OCIMetricKeys.VECTORED_WIRE_ATTEMPT_COUNT, wireAttempts);
        recordVectoredValue(OCIMetricKeys.VECTORED_REJECTED_EXECUTION_COUNT, rejectedExecutions);
        recordVectoredValue(OCIMetricKeys.VECTORED_CANCELLED_READ_COUNT, cancelledReads);
        recordVectoredValue(OCIMetricKeys.VECTORED_ETAG_VIOLATION_COUNT, etagViolations);
        recordVectoredValue(OCIMetricKeys.VECTORED_ACTIVE_REQUEST_COUNT, activeRequests,
                OCIMetricWithValue.Aggregation.LATEST);
        recordVectoredValue(OCIMetricKeys.VECTORED_PENDING_REQUEST_COUNT, pendingRequests,
                OCIMetricWithValue.Aggregation.LATEST);
        recordVectoredValue(
                OCIMetricKeys.VECTORED_PENDING_REQUEST_HIGH_WATER_MARK, pendingHighWaterMark,
                OCIMetricWithValue.Aggregation.MAXIMUM);
        recordVectoredValue(OCIMetricKeys.VECTORED_ACTIVE_BYTES, activeBytes,
                OCIMetricWithValue.Aggregation.LATEST);
    }

    private void recordVectoredValue(String key, long value) {
        recordVectoredValue(key, value, OCIMetricWithValue.Aggregation.SUM);
    }

    private void recordVectoredValue(String key, long value, OCIMetricWithValue.Aggregation aggregation) {
        ociMonitorPluginHandler.recordValue(key, value, aggregation);
    }

    @Override
    public int read(byte b[]) throws IOException {
        triggerStopWatch();
        try {

            int count;
            if (!firstReadFinished && b.length > FIRST_BYTE_LATENCY_BUFFER_SIZE) {
                byte[] firstByteBuffer = new byte[FIRST_BYTE_LATENCY_BUFFER_SIZE];
                count = sourceStream.read(firstByteBuffer);
                if (count != -1) {
                    System.arraycopy(firstByteBuffer, 0, b, 0, count);
                }
            } else {
                count = sourceStream.read(b);
            }
            recordStats(count);
            return count;
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    /**
     * Preserves Hadoop's optional ByteBuffer-readable capability through the monitoring wrapper.
     * When the wrapped stream only implements byte-array reads, copy through that API so existing
     * read metrics continue to observe the bytes.
     */
    @Override
    public int read(ByteBuffer target) throws IOException {
        triggerStopWatch();
        try {
            int count;
            if (sourceStream instanceof ByteBufferReadable) {
                try {
                    count = ((ByteBufferReadable) sourceStream).read(target);
                } catch (UnsupportedOperationException ignored) {
                    count = readIntoByteBuffer(target);
                }
            } else {
                count = readIntoByteBuffer(target);
            }
            recordStats(count);
            return count;
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    public int read(byte b[], int off, int len) throws IOException {
        triggerStopWatch();
        try {
            int count;
            if (!firstReadFinished && len > FIRST_BYTE_LATENCY_BUFFER_SIZE) {
                byte[] firstByteBuffer = new byte[FIRST_BYTE_LATENCY_BUFFER_SIZE];
                count = sourceStream.read(firstByteBuffer);
                if (count != -1) {
                    System.arraycopy(firstByteBuffer, 0, b, off, count);
                }
            } else {
                count = sourceStream.read(b, off, len);
            }
            recordStats(count);
            return count;
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    private int readIntoByteBuffer(ByteBuffer target) throws IOException {
        if (!target.hasRemaining()) {
            return 0;
        }
        byte[] bytes = new byte[Math.min(target.remaining(), 64 * 1024)];
        int count = sourceStream.read(bytes, 0, bytes.length);
        if (count > 0) {
            target.put(bytes, 0, count);
        }
        return count;
    }

    private void emitMetric(Exception e) {
        synchronized (metricsLock) {
            if (ociMonitorPluginHandler == null || !ociMonitorPluginHandler.isEnabled()
                    || metricEmitted) {
                return;
            }

            reconcileCompletedVectoredReads();

            totalElapsedTime = sw.elapsed(TimeUnit.MILLISECONDS);

            double throughput = 0.0d;
            if (totalBytesRead > 0 && totalElapsedTime > 0) {
                throughput = totalBytesRead / (totalElapsedTime / 1000.0);
            }

            int retryAttempts = retryMetricsCollector != null ? retryMetricsCollector.getAttemptCount() : 0;
            int retry503Count = retryMetricsCollector != null ? retryMetricsCollector.getRetry503Count() : 0;
            int retry429Count = retryMetricsCollector != null ? retryMetricsCollector.getRetry429Count() : 0;
            ociMonitorPluginHandler.recordStats(
                    OCIMetricKeys.READ, totalElapsedTime, ttfb, throughput, e, totalBytesRead,
                    retryAttempts, retry503Count, retry429Count);
            if (retryMetricsCollector != null) {
                retryMetricsCollector.close();
            }
            metricEmitted = true;
            pendingVectoredReads.clear();
        }
    }

    private void emitVectoredMetric() {
        synchronized (metricsLock) {
            if (ociMonitorPluginHandler != null && ociMonitorPluginHandler.isEnabled()
                    && !vectoredMetricEmitted
                    && sourceStream instanceof VectoredReadStatistics) {
                VectoredReadStatistics stats = (VectoredReadStatistics) sourceStream;
                ociMonitorPluginHandler.recordVectoredReadStats(
                        sw.elapsed(TimeUnit.MILLISECONDS),
                        stats.getVectoredReadOperations(),
                        stats.getVectoredRangesRequested(),
                        stats.getVectoredRangesMerged(),
                        stats.getVectoredBytesDiscarded(),
                        stats.getChangeDetectionViolations(),
                        stats.getVectoredReadExceptions());
                vectoredMetricEmitted = true;
            }
        }
    }

    public void close() throws IOException {
        synchronized (vectoredDispatchLock) {
            triggerStopWatch();
            try {
                sourceStream.close();
                synchronized (metricsLock) {
                    if (sw.isRunning()) {
                        sw.stop();
                    }
                }
                emitMetric(null);
                emitVectoredMetric();
            } catch (Exception e) {
                emitMetric(e);
                emitVectoredMetric();
                throw e;
            }
        }
    }

    @Override
    public void seek(long l) throws IOException {
        triggerStopWatch();
        try {
            sourceStream.seek(l);
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    @Override
    public long getPos() throws IOException {
        triggerStopWatch();
        try {
            return sourceStream.getPos();
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    @Override
    public boolean seekToNewSource(long l) throws IOException {
        triggerStopWatch();
        try {
            return sourceStream.seekToNewSource(l);
        } catch (Exception e) {
            emitMetric(e);
            throw e;
        }
    }

    @Override
    public int minSeekForVectorReads() {
        return sourceStream.minSeekForVectorReads();
    }

    @Override
    public int maxReadSizeForVectorReads() {
        return sourceStream.maxReadSizeForVectorReads();
    }

    @Override
    public long getVectoredReadOperations() {
        return vectoredReadStatistics().getVectoredReadOperations();
    }

    @Override
    public long getVectoredRangesRequested() {
        return vectoredReadStatistics().getVectoredRangesRequested();
    }

    @Override
    public long getVectoredRangesMerged() {
        return vectoredReadStatistics().getVectoredRangesMerged();
    }

    @Override
    public long getVectoredBytesDiscarded() {
        return vectoredReadStatistics().getVectoredBytesDiscarded();
    }

    @Override
    public long getVectoredGetRequests() {
        return vectoredReadStatistics().getVectoredGetRequests();
    }

    @Override
    public long getVectoredBytesRead() {
        return vectoredReadStatistics().getVectoredBytesRead();
    }

    @Override
    public long getChangeDetectionViolations() {
        return vectoredReadStatistics().getChangeDetectionViolations();
    }

    @Override
    public long getVectoredReadExceptions() {
        return vectoredReadStatistics().getVectoredReadExceptions();
    }

    private VectoredReadStatistics vectoredReadStatistics() {
        // The rollback path retains this wrapper around a plain positioned-read stream.
        return sourceStream instanceof VectoredReadStatistics
                ? (VectoredReadStatistics) sourceStream : NO_NATIVE_VECTORED_STATISTICS;
    }

    @Override
    public void readVectored(
            List<? extends FileRange> ranges,
            IntFunction<ByteBuffer> allocate) throws IOException {
        synchronized (vectoredDispatchLock) {
            triggerStopWatch();
            try {
                sourceStream.readVectored(ranges, allocate);
                trackVectoredReads(ranges);
            } catch (Exception e) {
                emitMetric(e);
                throw e;
            }
        }
    }

    @Override
    public void readVectored(
            List<? extends FileRange> ranges,
            IntFunction<ByteBuffer> allocate,
            Consumer<ByteBuffer> release) throws IOException {
        synchronized (vectoredDispatchLock) {
            triggerStopWatch();
            try {
                sourceStream.readVectored(ranges, allocate, release);
                trackVectoredReads(ranges);
            } catch (Exception e) {
                emitMetric(e);
                throw e;
            }
        }
    }

    @Override
    public void unbuffer() {
        StreamCapabilitiesPolicy.unbuffer(sourceStream);
    }

    @Override
    public boolean hasCapability(String capability) {
        return StoreImplementationUtils.hasCapability(sourceStream, capability);
    }

    @Override
    public IOStatistics getIOStatistics() {
        return IOStatisticsSupport.retrieveIOStatistics(sourceStream);
    }
}
