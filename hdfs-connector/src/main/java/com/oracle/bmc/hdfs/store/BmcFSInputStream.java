/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.google.common.annotations.VisibleForTesting;
import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.OCIMetricKeys;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener;
import net.jodah.failsafe.Failsafe;
import net.jodah.failsafe.RetryPolicy;
import java.io.EOFException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;

import com.oracle.bmc.hdfs.util.FSStreamUtils;
import org.apache.hadoop.fs.FSExceptionMessages;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem.Statistics;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

/**
 * Common implementation of {@link FSInputStream} that has basic read support, along with state validation.
 * Implementations should inherit from this class when there is not too much custom logic required to implement seek
 * behavior.
 */
@Slf4j
@RequiredArgsConstructor(access = AccessLevel.PUBLIC)
public abstract class BmcFSInputStream extends FSInputStream {
    private static final int EOF = -1;
    protected volatile RetryPolicy<Object> retryPolicy;
    protected final ObjectStorage objectStorage;
    protected final FileStatus status;
    protected final Supplier<GetObjectRequest.Builder> requestBuilder;
    protected  final int readMaxRetries;

    @Getter(value = AccessLevel.PROTECTED)
    protected final Statistics statistics;

    protected final RetryMetricsCollector retryMetricsCollector;

    @Setter(value = AccessLevel.PUBLIC)
    private RangeGetMetricsListener rangeGetMetricsListener;

    @Setter(value = AccessLevel.PROTECTED)
    @Getter(value = AccessLevel.PROTECTED)
    protected InputStream sourceInputStream;

    protected long currentPosition = 0;
    protected volatile boolean closed = false;

    @Override
    public long getPos() throws IOException {
        return this.currentPosition;
    }

    @Override
    public void seek(final long position) throws IOException {
        this.checkNotClosed();

        if (this.currentPosition == position) {
            LOG.debug("Already at desired position, nothing to seek");
            return;
        }

        if (position < 0) {
            throw new EOFException(FSExceptionMessages.NEGATIVE_SEEK);
        }

        if (position >= this.status.getLen()) {
            throw new EOFException(
                    "Cannot seek to " + position + " (file size : " + this.status.getLen() + ")");
        }

        this.currentPosition = this.doSeek(position);
        LOG.debug("Requested seek to {}, ended at position {}", position, this.currentPosition);
    }

    /**
     * Perform the requested seek operation. Note, if the subclass changes the input stream or closes it, a new one must
     * be provided and set using {@link #setSourceInputStream(InputStream)} before returning. The input stream that was
     * originally created (and wrapped by {@link #wrap(InputStream)} can be obtained from
     * {@link #getSourceInputStream()}.
     *
     * @param position
     *            The position to seek to.
     * @return The new position after seeking.
     * @throws IOException
     *             if the operation could not be completed
     */
    abstract protected long doSeek(long position) throws IOException;

    /**
     * There are no new sources, this method always returns false.
     * <p>
     * {@inheritDoc}
     */
    @Override
    public boolean seekToNewSource(final long arg0) throws IOException {
        // no new sources
        return false;
    }

    @Override
    public int read() throws IOException {
        LOG.debug("{}: Reading single byte from position {}", this, this.currentPosition);
        final AtomicInteger byteReadAtomic = new AtomicInteger();
        try {
            Failsafe.with(retryPolicy()).run(() -> {
                this.validateState(this.currentPosition);
                byteReadAtomic.set(this.sourceInputStream.read());
            });
        } catch (Exception e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            } else {
                throw e;
            }
        }

        final int byteRead = byteReadAtomic.get();
        if (byteRead != EOF) {
            this.currentPosition++;
            this.statistics.incrementBytesRead(1L);
        }
        return byteRead;
    }

    @Override
    public int read(final byte[] b, final int off, final int len) throws IOException {
        LOG.debug("{}: Attempting to read offset {} length {} from position {}", this, off, len, this.currentPosition);
        // Invalid caller arguments cannot be recovered by reopening the stream or retrying.
        if (b == null) {
            throw new NullPointerException("buffer must not be null");
        }
        // Subtraction avoids overflow when checking the end of the requested buffer range.
        if (off < 0 || len < 0 || off > b.length - len) {
            throw new IndexOutOfBoundsException(
                    "offset " + off + ", length " + len + ", buffer length " + b.length);
        }
        // see https://issues.apache.org/jira/browse/HDFS-10277
        if (len == 0) {
            return 0;
        }
        final AtomicInteger bytesReadAtomic = new AtomicInteger();
        try {
            Failsafe.with(retryPolicy()).run(() -> {
                this.validateState(this.currentPosition);
                bytesReadAtomic.set(this.sourceInputStream.read(b, off, len));
            });
        } catch (Exception e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            } else {
                throw e;
            }
        }

        final int bytesRead = bytesReadAtomic.get();
        if (bytesRead != EOF) {
            this.currentPosition += bytesRead;
            this.statistics.incrementBytesRead(bytesRead);
        }
        return bytesRead;
    }

    @Override
    public int available() throws IOException {
        this.validateState(this.currentPosition);

        final long bytesRemaining = this.status.getLen() - this.currentPosition;
        return bytesRemaining <= Integer.MAX_VALUE ? (int) bytesRemaining : Integer.MAX_VALUE;
    }

    @Override
    public void close() throws IOException {
        this.closed = true;
        super.close();
        if (this.sourceInputStream != null) {
            // specifications says close should not throw any IOExceptions
            FSStreamUtils.closeQuietly(this.sourceInputStream);
            this.sourceInputStream = null;
        }
    }

    /**
     * Release the current response without closing the logical stream or changing its position.
     * Built-in subclasses opt into CanUnbuffer after releasing any additional buffers they own;
     * custom subclasses must opt in explicitly rather than inherit a capability promise.
     */
    public void unbuffer() {
        InputStream previous = this.sourceInputStream;
        this.sourceInputStream = null;
        FSStreamUtils.closeQuietly(previous);
    }

    public boolean hasCapability(String capability) {
        return StreamCapabilities.UNBUFFER.equalsIgnoreCase(capability);
    }

    /**
     * Allows the subclass to wrap the raw input stream from Casper in another one if desired.
     *
     * @param rawInputStream
     *            The raw input stream.
     * @return An input stream to set as the source.
     * @throws IOException
     *             if the operation could not be completed.
     */
    protected InputStream wrap(final InputStream rawInputStream) throws IOException {
        return rawInputStream;
    }

    /**
     * Allows subclasses to validate the state of this stream. Involves:
     * <ol>
     * <li>Verifying the stream is not closed.</li>
     * <li>Creating a new input stream (and wrapping it with {@link #wrap(InputStream)})</li>
     * </ol>
     *
     * @param startPosition
     *            The starting byte offset.
     * @throws IOException
     *             if the filesystem could not be initialized
     */
    protected void validateState(final long startPosition) throws IOException {
        this.checkNotClosed();
        try {
            this.verifyInitialized(startPosition);
        } catch (final BmcException e) {
            throw new IOException("Unable to initialize data", e);
        }
    }

    protected void checkNotClosed() throws IOException {
        if (this.closed) {
            throw new IOException(FSExceptionMessages.STREAM_IS_CLOSED);
        }
    }

    private void verifyInitialized(final long startPosition) throws IOException, BmcException {
        if (this.sourceInputStream != null) {
            return;
        }

        // After unbuffering at EOF there is no response to read again, and a ranged GET starting
        // at the object length would be rejected by Object Storage.
        if (startPosition > 0 && startPosition == this.status.getLen()) {
            this.sourceInputStream = new ByteArrayInputStream(new byte[0]);
            return;
        }

        Range range = null;
        if (startPosition > 0) {
            LOG.debug("Initializing with start position {}", startPosition);
            // end is null as we want until the end of object
            range = new Range(startPosition, null);
        }

        GetObjectRequest request = this.requestBuilder.get().range(range).build();
        final boolean instrumentRangeGet = range != null
                && this.instrumentRangeGetsWhenInitializing()
                && this.rangeGetMetricsListener != null;
        final long rangeGetStartTimeNanos = instrumentRangeGet ? System.nanoTime() : 0L;
        boolean rangeGetIsOwnedByStream = false;
        RetryMetricsCollector requestCollector = requestRetryMetricsCollector();

        try (RetryMetricsCollector collector = requestCollector) {
            final GetObjectResponse response = this.objectStorage.getObject(request.toBuilder()
                    .retryConfiguration(collector.getRetryConfiguration()).build());
            LOG.debug(
                    "New stream, opened object with etag {} and size {}",
                    response.getETag(),
                    response.getContentLength());
            InputStream dataStream = response.getInputStream();
            if (instrumentRangeGet) {
                dataStream = new RangeGetMetricsInputStream(dataStream, rangeGetStartTimeNanos, collector);
            }
            this.sourceInputStream = this.wrap(dataStream);
            rangeGetIsOwnedByStream = instrumentRangeGet;
            // if range request, use the first byte returned, else it's just 0 (startPosition)
            if (range != null) {
                this.currentPosition = response.getContentRange().getStartByte();
            } else {
                this.currentPosition = startPosition;
            }
        } catch (IOException | RuntimeException e) {
            // A failed GetObject does not produce a stream that can report its own outcome.
            if (instrumentRangeGet && !rangeGetIsOwnedByStream) {
                recordRangeGetMetric(rangeGetStartTimeNanos, 0, e, requestCollector);
            }
            throw e;
        }
    }

    /** Configure a newly created built-in stream before exposing it to readers. Keep existing constructors compatible. */
    synchronized BmcFSInputStream configureReadRetries(BmcPropertyAccessor properties) {
        if (retryPolicy != null) {
            throw new IllegalStateException("Read retry policy is already initialized");
        }
        boolean backoff = properties.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED);
        long delay = properties.asLong().get(BmcProperties.READ_RETRY_DELAY_MILLIS);
        long maxDelay = backoff ? properties.asLong().get(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS) : delay;
        long jitter = properties.asLong().get(BmcProperties.READ_RETRY_JITTER_MILLIS);
        retryPolicy = createReadRetryPolicy(backoff, delay, maxDelay, jitter);
        return this;
    }

    /**
     * Whether a range request created while initializing this stream should be measured. Read-ahead
     * streams report their range requests in {@link #readAllBytes(Range, byte[])}, while a direct
     * stream consumes the response body progressively and therefore reports it from the body wrapper.
     */
    protected boolean instrumentRangeGetsWhenInitializing() {
        return false;
    }

    protected RangeGetMetricsListener getRangeGetMetricsListener() {
        return rangeGetMetricsListener;
    }

    public RetryPolicy retryPolicy() {
        if (retryPolicy != null) {
            return retryPolicy;
        }
        synchronized (this) {
            if (this.retryPolicy == null) {
                this.retryPolicy = createReadRetryPolicy(false,
                        (Long) BmcProperties.READ_RETRY_DELAY_MILLIS.getDefaultValue(),
                        (Long) BmcProperties.READ_RETRY_MAX_DELAY_MILLIS.getDefaultValue(),
                        (Long) BmcProperties.READ_RETRY_JITTER_MILLIS.getDefaultValue());
            }
        }
        return this.retryPolicy;
    }

    private RetryPolicy<Object> createReadRetryPolicy(boolean backoff, long delay, long maxDelay, long jitter) {
        // Failsafe represents durations in nanoseconds internally.
        long maxMillis = Long.MAX_VALUE / 1_000_000;
        if (delay <= 0 || delay > maxMillis) {
            throw new IllegalArgumentException(BmcProperties.READ_RETRY_DELAY_MILLIS.getPropertyName()
                    + " must be positive and fit in nanoseconds");
        }
        if (backoff && (maxDelay < delay || maxDelay > maxMillis)) {
            throw new IllegalArgumentException(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS.getPropertyName()
                    + " must be at least the initial delay and fit in nanoseconds");
        }
        if (jitter < 0 || jitter > delay) {
            throw new IllegalArgumentException(BmcProperties.READ_RETRY_JITTER_MILLIS.getPropertyName()
                    + " must be between zero and the initial/fixed delay");
        }
        LOG.info("Read retry policy: maximum retries {}, backoff {}, delay {}ms, maximum base delay {}ms, jitter {}ms",
                readMaxRetries, backoff, delay, backoff ? maxDelay : delay, jitter);
        RetryPolicy<Object> policy = new RetryPolicy<>()
                .handleIf(e -> !this.closed)
                .withMaxRetries(readMaxRetries)
                .onRetry(e -> {
                    LOG.info("Read failed, possibly a stale connection. Will close connection and " +
                                    "re-attempt. Message: {}, Retry count {}",
                            e.getLastFailure().getMessage(), e.getAttemptCount());
                    // reset sourceInputStream, call verifyInitialized to rebuild if needed.
                    FSStreamUtils.closeQuietly(sourceInputStream);
                    sourceInputStream = null;
                })
                .onRetriesExceeded(e -> {
                    LOG.error("Retries exhausted. Last failure: ", e.getFailure());
                    FSStreamUtils.closeQuietly(sourceInputStream);
                    sourceInputStream = null;
                });
        if (backoff && maxDelay > delay) {
            policy.withBackoff(delay, maxDelay, ChronoUnit.MILLIS);
        } else {
            policy.withDelay(Duration.ofMillis(delay));
        }
        if (jitter > 0) {
            policy.withJitter(Duration.ofMillis(jitter));
        }
        return policy;
    }

    protected void readAllBytes(Range range, byte[] b) throws IOException {
        final long startTimeNanos = System.nanoTime();
        Exception failure = null;
        RetryMetricsCollector requestCollector = requestRetryMetricsCollector();
        try (RetryMetricsCollector collector = requestCollector) {
            Failsafe.with(retryPolicy()).run(() -> {
                GetObjectRequest request = this.requestBuilder.get().range(range).build();
                final GetObjectResponse response = this.objectStorage.getObject(request.toBuilder()
                        .retryConfiguration(collector.getRetryConfiguration()).build());
                try (final InputStream is = response.getInputStream()) {
                    readAllBytes(is, b);
                }
            });
        } catch (Exception e) {
            failure = e;
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            } else {
                throw e;
            }
        } finally {
            recordRangeGetMetric(startTimeNanos, b.length, failure, requestCollector);
        }
    }

    private RetryMetricsCollector requestRetryMetricsCollector() {
        if (rangeGetMetricsListener == null) {
            return retryMetricsCollector;
        }
        // The nested retry condition records this request separately and delegates to the
        // stream collector exactly once, retaining READ totals even when requests overlap.
        return new RetryMetricsCollector(
                retryMetricsCollector.getRetryConfiguration(), OCIMetricKeys.READ);
    }

    private void recordRangeGetMetric(
            long startTimeNanos,
            long bytesRead,
            Exception failure,
            RetryMetricsCollector collector) {
        if (rangeGetMetricsListener == null) {
            return;
        }

        long elapsedTimeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNanos);
        try {
            rangeGetMetricsListener.recordRangeGet(
                    elapsedTimeMillis,
                    failure == null ? bytesRead : 0,
                    failure,
                    collector.getAttemptCount(),
                    collector.getRetry503Count(),
                    collector.getRetry429Count());
        } catch (RuntimeException metricsFailure) {
            LOG.warn("Unable to record range GET metrics", metricsFailure);
        }
    }

    /** Reports the result of one direct-stream Range GET exactly once. */
    private final class RangeGetMetricsInputStream extends InputStream {
        private final InputStream delegate;
        private final long startTimeNanos;
        private final RetryMetricsCollector collector;
        private final AtomicBoolean metricRecorded = new AtomicBoolean(false);
        private long bytesRead;

        private RangeGetMetricsInputStream(
                InputStream delegate, long startTimeNanos, RetryMetricsCollector collector) {
            this.delegate = delegate;
            this.startTimeNanos = startTimeNanos;
            this.collector = collector;
        }

        @Override
        public int read() throws IOException {
            try {
                int value = delegate.read();
                if (value == EOF) {
                    recordMetric(null);
                } else {
                    bytesRead++;
                }
                return value;
            } catch (IOException e) {
                recordMetric(e);
                throw e;
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            try {
                int count = delegate.read(b, off, len);
                if (count == EOF) {
                    recordMetric(null);
                } else if (count > 0) {
                    bytesRead += count;
                }
                return count;
            } catch (IOException e) {
                recordMetric(e);
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            try {
                delegate.close();
                recordMetric(null);
            } catch (IOException e) {
                recordMetric(e);
                throw e;
            }
        }

        private void recordMetric(Exception failure) {
            if (metricRecorded.compareAndSet(false, true)) {
                recordRangeGetMetric(startTimeNanos, bytesRead, failure, collector);
            }
        }
    }

    protected void readAllBytes(InputStream is, byte[] b) throws IOException {
        int offset = 0;
        int n = b.length;
        while (n > 0) {
            int i = is.read(b, offset, n);
            if (i <= 0) throw new IOException("Unexpected EOF");
            offset += i;
            n -= i;
        }
    }
}
