/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem.Statistics;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.apache.hadoop.fs.statistics.IOStatisticsSource;
import org.apache.hadoop.fs.statistics.impl.IOStatisticsBinding;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;

/**
 * FSInputStream implementation that supports Hadoop Vectored IO API (readVectored).
 *
 * <p>This stream extends {@link BmcDirectFSInputStream} to inherit standard read/seek behavior,
 * and adds support for parallel reading of multiple file ranges via the vectored read API.</p>
 *
 * <h3>Key Features:</h3>
 * <ul>
 *   <li>Parallel HTTP Range GET requests for multiple file ranges</li>
 *   <li>Automatic merging of close ranges to reduce request count</li>
 *   <li>CompletableFuture-based async result delivery</li>
 *   <li>Graceful cancellation via unbuffer()</li>
 *   <li>Integration with existing retry mechanism</li>
 * </ul>
 *
 * <h3>Configuration:</h3>
 * <ul>
 *   <li>minSeekForVectorReads: Minimum gap to avoid merging (default: 128KB)</li>
 *   <li>maxReadSizeForVectorReads: Maximum merged range size (default: 2MB)</li>
 *   <li>activeRangeReads: Concurrent reads per stream (default: 4)</li>
 *   <li>maxRangesPerRequest: Logical ranges accepted per call (default: 1,024)</li>
 *   <li>maxTotalRequestedBytes: Aggregate logical bytes accepted per call (default: 1 GiB)</li>
 *   <li>maxPhysicalReads: Planned Object Storage reads per call (default: 1,024)</li>
 * </ul>
 *
 * @see VectoredReadContext
 * @see BmcVectoredReadUtils
 * @see BmcCombinedFileRange
 */
@Slf4j
public class BmcVectoredFSInputStream extends BmcDirectFSInputStream
        implements CanUnbuffer, StreamCapabilities, VectoredReadStatistics, IOStatisticsSource {

    /**
     * Configuration context for vectored read operations.
     */
    private final VectoredReadContext vectoredContext;

    /**
     * Executor service for parallel range reads.
     */
    private final ExecutorService executor;

    /** Tasks waiting for a stream-level execution slot; these never occupy executor threads. */
    private final ConcurrentLinkedQueue<PendingReadTask> dispatchQueue = new ConcurrentLinkedQueue<>();

    /** Number of this stream's tasks submitted to the shared executor and not yet completed. */
    private final AtomicInteger activeReadTasks = new AtomicInteger(0);

    /** Serializes dispatcher pumps without holding a lock while executing user-supplied executors. */
    private final AtomicBoolean dispatchInProgress = new AtomicBoolean(false);

    /** Object version captured by the HEAD performed before the stream was opened. */
    private final String openETag;

    /** Retry timing is immutable and independent of the sequential stream's retry callbacks. */
    private volatile ReadRetrySettings vectoredRetrySettings = new ReadRetrySettings(
            false,
            (Long) BmcProperties.READ_RETRY_DELAY_MILLIS.getDefaultValue(),
            (Long) BmcProperties.READ_RETRY_MAX_DELAY_MILLIS.getDefaultValue(),
            (Long) BmcProperties.READ_RETRY_JITTER_MILLIS.getDefaultValue());

    private static final class ReadRetrySettings {
        private final boolean backoff;
        private final long delay;
        private final long maxDelay;
        private final long jitter;

        private ReadRetrySettings(boolean backoff, long delay, long maxDelay, long jitter) {
            this.backoff = backoff;
            this.delay = delay;
            this.maxDelay = maxDelay;
            this.jitter = jitter;
        }

        private long delayAfter(int failures) {
            long base = delay;
            if (backoff) {
                for (int i = 1; i < failures && base < maxDelay; i++) {
                    base = base > maxDelay / 2 ? maxDelay : Math.min(maxDelay, base * 2);
                }
            }
            long randomized = jitter == 0 ? base
                    : base + ThreadLocalRandom.current().nextLong(-jitter, jitter + 1);
            return Math.min(Long.MAX_VALUE / 1_000_000L, randomized);
        }
    }

    /** Active asynchronous batches, used by unbuffer()/close() for cooperative cancellation. */
    private final ConcurrentLinkedQueue<VectoredReadBatch> activeBatches = new ConcurrentLinkedQueue<>();

    private AsyncRangeGetTransport asyncTransport;
    private BmcAsyncVectoredAdmissionController asyncAdmission;
    private ScheduledExecutorService asyncRetryScheduler;
    private Supplier<RetryMetricsCollector> asyncRetryCollectors;

    void setAsyncTransport(AsyncRangeGetTransport transport,
            BmcAsyncVectoredAdmissionController admission,
            ScheduledExecutorService retryScheduler,
            Supplier<RetryMetricsCollector> collectors) {
        this.asyncTransport = java.util.Objects.requireNonNull(transport, "transport");
        this.asyncAdmission = java.util.Objects.requireNonNull(admission, "admission");
        this.asyncRetryScheduler = java.util.Objects.requireNonNull(retryScheduler, "retryScheduler");
        this.asyncRetryCollectors = java.util.Objects.requireNonNull(collectors, "collectors");
    }

    // Statistics counters
    private final AtomicLong vectoredReadOperations = new AtomicLong(0);
    private final AtomicLong vectoredRangesRequested = new AtomicLong(0);
    private final AtomicLong vectoredCombinedRanges = new AtomicLong(0);
    private final AtomicLong vectoredRangesMerged = new AtomicLong(0);
    private final AtomicLong vectoredBytesDiscarded = new AtomicLong(0);
    private final AtomicLong vectoredGetRequests = new AtomicLong(0);
    private final AtomicLong vectoredBytesRead = new AtomicLong(0);
    private final AtomicLong vectoredReadExceptions = new AtomicLong(0);

    /** Last ETag observed, retained only for diagnostics and compatibility with the test accessor. */
    private final AtomicReference<String> lastExpectedETag = new AtomicReference<>(null);

    /**
     * Counter for change detection violations.
     */
    private final AtomicLong changeDetectionViolations = new AtomicLong(0);

    /** Live Hadoop-standard counters backed by the stream's existing atomic statistics. */
    private final IOStatistics ioStatistics = IOStatisticsBinding.dynamicIOStatistics()
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames
                            .STREAM_READ_VECTORED_OPERATIONS,
                    vectoredReadOperations)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames
                            .STREAM_READ_VECTORED_INCOMING_RANGES,
                    vectoredRangesRequested)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames
                            .STREAM_READ_VECTORED_COMBINED_RANGES,
                    vectoredCombinedRanges)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames
                            .STREAM_READ_VECTORED_READ_BYTES_DISCARDED,
                    vectoredBytesDiscarded)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StoreStatisticNames.ACTION_HTTP_GET_REQUEST,
                    vectoredGetRequests)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_TOTAL_BYTES,
                    vectoredBytesRead)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_EXCEPTIONS,
                    vectoredReadExceptions)
            .withAtomicLongCounter(
                    org.apache.hadoop.fs.statistics.StreamStatisticNames
                            .STREAM_READ_VERSION_MISMATCHES,
                    changeDetectionViolations)
            .build();

    /**
     * Default buffer release consumer that does nothing (for heap buffers).
     */
    private static final Consumer<ByteBuffer> DEFAULT_RELEASE = buffer -> { };

    private static final String STOPPED_MESSAGE = "Vectored IO operations have been stopped";

    /**
     * Upper bound on the temporary transfer buffer used while streaming a merged response.
     * The caller-owned destination buffers hold the requested bytes; this scratch buffer is
     * reused both for filling them and for draining unrequested gaps.
     */
    static final int MERGED_READ_SCRATCH_BUFFER_SIZE = 64 * 1024;

    /** Publishes failure accounting before consumers can observe the failed read. */
    private static final class RangeReadFuture extends CompletableFuture<ByteBuffer> {
        private final AtomicLong exceptionCounter;
        private boolean completionClaimed;

        private RangeReadFuture(AtomicLong exceptionCounter) {
            this.exceptionCounter = exceptionCounter;
        }

        /** The monitor protects only ownership; completing a future runs caller callbacks. */
        private synchronized boolean claimCompletion() {
            if (completionClaimed) {
                return false;
            }
            completionClaimed = true;
            return true;
        }

        @Override
        public boolean complete(ByteBuffer value) {
            return claimCompletion() && super.complete(value);
        }

        @Override
        public boolean completeExceptionally(Throwable failure) {
            java.util.Objects.requireNonNull(failure, "failure");
            return claimCompletion() && super.completeExceptionally(failure);
        }

        private boolean completeReadExceptionally(Throwable failure) {
            java.util.Objects.requireNonNull(failure, "failure");
            if (!claimCompletion()) {
                return false;
            }
            exceptionCounter.incrementAndGet();
            return super.completeExceptionally(failure);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return claimCompletion() ? super.cancel(mayInterruptIfRunning) : isCancelled();
        }

        @Override
        public void obtrudeValue(ByteBuffer value) {
            awaitClaimedPublication();
            super.obtrudeValue(value);
        }

        @Override
        public void obtrudeException(Throwable failure) {
            java.util.Objects.requireNonNull(failure, "failure");
            awaitClaimedPublication();
            super.obtrudeException(failure);
        }

        /** Forced overwrites follow an already claimed initial result, without holding a lock. */
        private void awaitClaimedPublication() {
            if (!claimCompletion()) {
                try {
                    super.join();
                } catch (java.util.concurrent.CompletionException
                        | java.util.concurrent.CancellationException alreadyCompleted) {
                    // An exceptional initial result can still be forcibly overwritten.
                }
            }
        }
    }

    /** One logical call whose physical reads share the stream's dispatch window. */
    private final class VectoredReadBatch {
        // FileRange.data may be replaced by a later invocation after cancellation. Workers must
        // complete the original futures, never consult mutable FileRange.data after dispatch.
        private final Map<FileRange, RangeReadFuture> futures;
        private final AtomicBoolean stopped = new AtomicBoolean(false);
        private final AtomicBoolean metricsRecorded = new AtomicBoolean();
        private final AtomicLong wireAttempts = new AtomicLong();
        private final AtomicLong rejected = new AtomicLong();
        private final AtomicLong cancelled = new AtomicLong();
        private final AtomicLong etagViolations = new AtomicLong();
        private final long started = System.nanoTime();
        private long logicalBytes;
        private long physicalBytes;
        private int physicalReads;
        private int incomingNonEmptyRanges;
        private volatile Exception failure;
        private volatile IOException versionMismatch;

        private VectoredReadBatch(Map<FileRange, RangeReadFuture> futures) {
            this.futures = futures;
            for (Map.Entry<FileRange, RangeReadFuture> entry : futures.entrySet()) {
                logicalBytes += entry.getKey().getLength();
                entry.getValue().whenComplete((buffer, failure) -> {
                    synchronized (this) {
                        notifyAll();
                    }
                });
            }
        }

        private RangeReadFuture future(FileRange range) {
            return futures.get(range);
        }
        private final AtomicReference<String> expectedETag = new AtomicReference<>(
                vectoredContext.isChangeDetectionEnabled() ? openETag : null);
        private final ConcurrentLinkedQueue<PendingReadTask> pendingTasks = new ConcurrentLinkedQueue<>();
        private volatile boolean dispatchComplete;

        private void add(PendingReadTask task) {
            pendingTasks.add(task);
            // Do not leave a task queued if stop raced with dispatch.
            if (stopped.get()) {
                task.cancelIfQueued();
            }
        }

        private void remove(PendingReadTask task) {
            pendingTasks.remove(task);
            removeIfComplete();
        }

        private void finishDispatch() {
            dispatchComplete = true;
            removeIfComplete();
        }

        private void removeIfComplete() {
            if (dispatchComplete && pendingTasks.isEmpty()) {
                activeBatches.remove(this);
                recordBatchMetrics(this);
            }
        }

        private void stop() {
            synchronized (this) {
                stopped.set(true);
                notifyAll();
            }
            for (PendingReadTask task : pendingTasks) {
                task.cancelIfQueued();
            }
        }
    }

    /** Binds the SDK callable to its task before it is submitted to an executor. */
    private final class ReadTaskBody implements Callable<Void> {
        private final Function<PendingReadTask, Void> action;
        private PendingReadTask task;

        private ReadTaskBody(Function<PendingReadTask, Void> action) {
            this.action = action;
        }

        @Override
        public Void call() {
            return action.apply(task);
        }
    }

    private final class PendingReadTask extends FutureTask<Void> {
        private static final int QUEUED = 0;
        private static final int RESERVED = 1;
        private static final int RUNNING = 2;
        private static final int CANCELLED = 3;
        private static final int FINISHED = 4;

        private final VectoredReadBatch batch;
        private final Consumer<PendingReadTask> onCancel;
        private final BiConsumer<PendingReadTask, Exception> onDispatchFailure;
        private int lifecycle = QUEUED;
        private boolean slotReserved;
        private int pendingPublications;
        private AsyncRead asyncRead;

        private PendingReadTask(
                VectoredReadBatch batch,
                Function<PendingReadTask, Void> action,
                Consumer<PendingReadTask> onCancel,
                BiConsumer<PendingReadTask, Exception> onDispatchFailure) {
            this(batch, new ReadTaskBody(action), onCancel, onDispatchFailure);
        }

        private PendingReadTask(
                VectoredReadBatch batch,
                ReadTaskBody body,
                Consumer<PendingReadTask> onCancel,
                BiConsumer<PendingReadTask, Exception> onDispatchFailure) {
            super(body);
            body.task = this;
            this.batch = batch;
            this.onCancel = onCancel;
            this.onDispatchFailure = onDispatchFailure;
        }

        private synchronized boolean tryReserveSlot() {
            if (lifecycle != QUEUED) {
                return false;
            }
            lifecycle = RESERVED;
            slotReserved = true;
            return true;
        }

        private boolean cancelIfQueued() {
            if (asyncRead != null) {
                return asyncRead.cancel(createStoppedException());
            }
            if (!claimCancellation()) {
                return false;
            }
            try {
                onCancel.accept(this);
            } finally {
                super.cancel(false);
            }
            return true;
        }

        private void failDispatch(Exception failure) {
            if (asyncRead != null) {
                asyncRead.finishAsync(failure);
                return;
            }
            if (!claimCancellation()) {
                return;
            }
            try {
                onDispatchFailure.accept(this, failure);
            } finally {
                super.cancel(false);
            }
        }

        private synchronized boolean claimCancellation() {
            if (lifecycle != QUEUED && lifecycle != RESERVED) {
                return false;
            }
            lifecycle = CANCELLED;
            return true;
        }

        @Override
        public void run() {
            synchronized (this) {
                if (lifecycle != RESERVED) {
                    return;
                }
                lifecycle = RUNNING;
            }
            if (asyncRead == null) {
                super.run();
            } else {
                asyncRead.start();
            }
        }

        /** Frees the stream dispatch slot before any public range callback can block. */
        private void releaseSlot() {
            boolean releaseSlot;
            synchronized (this) {
                releaseSlot = slotReserved;
                slotReserved = false;
            }
            if (releaseSlot) {
                activeReadTasks.decrementAndGet();
                dispatchPendingReads();
            }
        }

        /** Marks physical work finished; pending publications still keep the batch active. */
        private void completeAsync() {
            set(null);
        }

        private void publishBuffer(FileRange range, ByteBuffer buffer, Consumer<ByteBuffer> release) {
            publish(() -> {
                if (!batch.future(range).complete(buffer)) {
                    releaseBuffer(buffer, release);
                }
            });
        }

        private void publishFailure(FileRange range, IOException failure) {
            publish(() -> batch.future(range).completeReadExceptionally(failure));
        }

        /**
         * A completion may invoke arbitrary synchronous consumer callbacks. Keep those callbacks
         * off the read executor and publish merged siblings independently: a callback may wait
         * for another range. Use the existing shared completion pool, rather than a thread per
         * range. CompletableFuture waits on its workers use ForkJoinPool managed blocking.
         */
        private void publish(Runnable publication) {
            synchronized (this) {
                pendingPublications++;
            }
            releaseSlot();
            try {
                ForkJoinPool.commonPool().execute(() -> {
                    try {
                        publication.run();
                    } finally {
                        publicationDone();
                    }
                });
            } catch (RuntimeException | Error failure) {
                publicationDone();
                throw failure;
            }
        }

        private void publicationDone() {
            boolean complete;
            synchronized (this) {
                pendingPublications--;
                complete = lifecycle == FINISHED && pendingPublications == 0;
            }
            if (complete) {
                batch.remove(this);
            }
        }

        @Override
        protected void done() {
            boolean complete;
            synchronized (this) {
                lifecycle = FINISHED;
                complete = pendingPublications == 0;
            }
            releaseSlot();
            if (complete) {
                batch.remove(this);
            }
        }
    }

    /**
     * Creates a new BmcVectoredFSInputStream.
     *
     * @param objectStorage OCI Object Storage client
     * @param status file status containing file metadata
     * @param requestBuilder supplier for GetObjectRequest.Builder
     * @param readMaxRetries maximum retry attempts for failed reads
     * @param statistics Hadoop filesystem statistics
     * @param executor executor service for parallel reads
     * @param vectoredContext configuration for vectored read operations
     * @param retryMetricsCollector collector for retry metrics
     */
    public BmcVectoredFSInputStream(
            final ObjectStorage objectStorage,
            final FileStatus status,
            final Supplier<GetObjectRequest.Builder> requestBuilder,
            final int readMaxRetries,
            final Statistics statistics,
            final ExecutorService executor,
            final VectoredReadContext vectoredContext,
            final RetryMetricsCollector retryMetricsCollector) {
        super(objectStorage, status, requestBuilder, readMaxRetries, statistics, retryMetricsCollector);

        this.executor = executor;
        this.vectoredContext = vectoredContext != null ? vectoredContext : VectoredReadContext.getDefault();

        // Validate configuration to fail fast on misconfiguration
        this.vectoredContext.validate();

        this.openETag = status instanceof BmcFileStatus ? ((BmcFileStatus) status).getETag() : null;
        if (this.vectoredContext.isChangeDetectionEnabled()) {
            this.lastExpectedETag.set(this.openETag);
        }

        LOG.info(
                "Created BmcVectoredFSInputStream with context: {}, object version pinned: {}",
                this.vectoredContext,
                this.openETag != null);
    }

    @Override
    synchronized BmcFSInputStream configureReadRetries(BmcPropertyAccessor properties) {
        super.configureReadRetries(properties);
        boolean backoff = properties.asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED);
        long delay = properties.asLong().get(BmcProperties.READ_RETRY_DELAY_MILLIS);
        vectoredRetrySettings = new ReadRetrySettings(
                backoff, delay,
                backoff ? properties.asLong().get(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS) : delay,
                properties.asLong().get(BmcProperties.READ_RETRY_JITTER_MILLIS));
        return this;
    }

    /**
     * Advertises the configured merge threshold through Hadoop's vectored-read API.
     */
    @Override
    public int minSeekForVectorReads() {
        return vectoredContext.getMinSeekForVectorReads();
    }

    /**
     * Advertises the configured maximum combined range through Hadoop's vectored-read API.
     */
    @Override
    public int maxReadSizeForVectorReads() {
        return vectoredContext.getMaxReadSizeForVectorReads();
    }

    @Override
    public boolean hasCapability(String capability) {
        return StreamCapabilities.VECTOREDIO.equalsIgnoreCase(capability)
                || StreamCapabilities.UNBUFFER.equalsIgnoreCase(capability);
    }

    @Override
    public IOStatistics getIOStatistics() {
        return ioStatistics;
    }

    /**
     * Read data from multiple file ranges in parallel.
     *
     * <p>This method initiates parallel HTTP GET requests for the specified ranges.
     * Each range's data is available via its CompletableFuture (getData()).</p>
     *
     * @param ranges list of file ranges to read
     * @param allocate function to allocate ByteBuffer for each range
     * @throws IOException if validation fails or stream is closed
     */
    @Override
    public void readVectored(
            final List<? extends FileRange> ranges,
            final IntFunction<ByteBuffer> allocate) throws IOException {
        readVectored(ranges, allocate, DEFAULT_RELEASE);
    }

    /**
     * Read data from multiple file ranges in parallel with buffer release callback.
     *
     * <p>This is the primary vectored read implementation. It:</p>
     * <ol>
     *   <li>Validates and sorts the input ranges</li>
     *   <li>Determines if ranges should be merged or read individually</li>
     *   <li>Submits parallel read tasks to the executor</li>
     *   <li>Each task fetches data and completes the range's future</li>
     * </ol>
     *
     * <p>Dispatch is synchronized to protect FileRange future initialization.
     * Asynchronous work uses batch-scoped ETag and cancellation state, so two
     * calls may remain in flight without corrupting each other's integrity state.</p>
     *
     * @param ranges list of file ranges to read
     * @param allocate function to allocate ByteBuffer for each range
     * @param release callback to release buffer on failure (for direct buffers)
     * @throws IOException if validation fails or stream is closed
     */
    @Override
    public synchronized void readVectored(
            final List<? extends FileRange> ranges,
            final IntFunction<ByteBuffer> allocate,
            final Consumer<ByteBuffer> release) throws IOException {

        // Validate stream state
        checkNotClosed();

        // Spec-mandated null-checks (matches S3AInputStream.readVectored).
        // Fails fast with NullPointerException before any state mutation so
        // that a buggy caller gets a clear diagnostic rather than an NPE
        // surfacing from deep inside a task body.
        java.util.Objects.requireNonNull(ranges, "ranges");
        java.util.Objects.requireNonNull(allocate, "allocate");
        java.util.Objects.requireNonNull(release, "release");

        if (ranges.isEmpty()) {
            LOG.debug("Empty range list provided, nothing to read");
            return;
        }

        Map<FileRange, RangeReadFuture> futures = initializeRangeFutures(ranges);

        LOG.debug("Starting vectored read for {} ranges on {}", ranges.size(), status.getPath());

        // Validate and sort ranges. Validation failures are reported
        // synchronously, as required by Hadoop's vectored-read contract.
        List<? extends FileRange> sortedRanges;
        try {
            sortedRanges = BmcVectoredReadUtils.validateAndSortRanges(
                    ranges, status.getLen(), vectoredContext.getMaxRangesPerRequest());
        } catch (EOFException e) {
            completeAllExceptionally(futures, e);
            throw e;
        } catch (IllegalArgumentException e) {
            completeAllExceptionally(futures, e);
            throw e;
        }

        // Plan the complete operation before invoking the caller's allocator or
        // dispatching any work. This makes all resource-limit failures atomic.
        List<FileRange> nonEmptyRanges = new ArrayList<>();
        for (FileRange range : sortedRanges) {
            if (range.getLength() != 0) {
                nonEmptyRanges.add(range);
            }
        }

        final boolean disjoint = BmcVectoredReadUtils.isOrderedDisjoint(
                nonEmptyRanges, vectoredContext.getMinSeekForVectorReads());
        final List<BmcCombinedFileRange> combinedRanges = disjoint
                ? null
                : BmcVectoredReadUtils.mergeSortedRanges(
                        nonEmptyRanges,
                        vectoredContext.getMinSeekForVectorReads(),
                        vectoredContext.getMaxReadSizeForVectorReads());
        final int plannedPhysicalReads = disjoint
                ? nonEmptyRanges.size()
                : combinedRanges.size();
        try {
            validateResourceLimits(sortedRanges, plannedPhysicalReads);
        } catch (IllegalArgumentException e) {
            completeAllExceptionally(futures, e);
            throw e;
        }

        // Update statistics only after the request has passed every synchronous validation.
        vectoredReadOperations.incrementAndGet();
        vectoredRangesRequested.addAndGet(sortedRanges.size());

        VectoredReadBatch batch = new VectoredReadBatch(futures);
        batch.physicalReads = plannedPhysicalReads;
        batch.incomingNonEmptyRanges = nonEmptyRanges.size();
        batch.physicalBytes = futures.keySet().stream().mapToLong(FileRange::getLength).sum()
                + (combinedRanges == null ? 0 : BmcVectoredReadUtils.calculateTotalGapBytes(combinedRanges));
        activeBatches.add(batch);
        if (closed) {
            batch.stop();
        }

        // A zero-length range is valid in Hadoop's contract. Complete it
        // without issuing an invalid HTTP range request ending at offset - 1.
        for (FileRange range : sortedRanges) {
            if (range.getLength() == 0) {
                completeZeroLengthRange(batch, range, allocate, release);
            }
        }
        if (plannedPhysicalReads == 0) {
            batch.finishDispatch();
            return;
        }

        try {
            // Determine read strategy: disjoint or merged
            if (disjoint) {
                LOG.debug("Ranges are disjoint, reading {} ranges individually", nonEmptyRanges.size());
                vectoredCombinedRanges.addAndGet(nonEmptyRanges.size());
                readDisjointRanges(batch, nonEmptyRanges, allocate, release);
            } else {
                LOG.debug("Ranges are close, merging before read");
                readMergedRanges(
                        batch, nonEmptyRanges.size(), combinedRanges, allocate, release);
            }
        } finally {
            batch.finishDispatch();
        }
    }

    private void validateResourceLimits(
            List<? extends FileRange> sortedRanges,
            int plannedPhysicalReads) {
        long totalRequestedBytes = 0;
        for (FileRange range : sortedRanges) {
            int length = range.getLength();
            if (totalRequestedBytes > Long.MAX_VALUE - length) {
                throw new IllegalArgumentException(
                        "Aggregate requested bytes overflowed a signed 64-bit value");
            }
            totalRequestedBytes += length;
        }
        if (totalRequestedBytes > vectoredContext.getMaxTotalRequestedBytes()) {
            throw new IllegalArgumentException(
                    "Aggregate requested bytes " + totalRequestedBytes
                            + " exceeds configured maximum of "
                            + vectoredContext.getMaxTotalRequestedBytes());
        }
        if (plannedPhysicalReads > vectoredContext.getMaxPhysicalReads()) {
            throw new IllegalArgumentException(
                    "Planned physical reads " + plannedPhysicalReads
                            + " exceeds configured maximum of "
                            + vectoredContext.getMaxPhysicalReads());
        }
    }

    private void completeZeroLengthRange(
            VectoredReadBatch batch,
            FileRange range,
            IntFunction<ByteBuffer> allocate,
            Consumer<ByteBuffer> release) {
        ByteBuffer buffer = null;
        try {
            buffer = allocate.apply(0);
            if (buffer == null) {
                throw new IOException("Buffer allocator returned null");
            }
            buffer.limit(buffer.position());
            if (!batch.future(range).complete(buffer)) {
                releaseBuffer(buffer, release);
            }
        } catch (Throwable e) {
            handleRangeReadFailure(null, batch, range, buffer, release, e);
        }
    }

    /**
     * Reads disjoint ranges in parallel without merging.
     */
    private void readDisjointRanges(
            final VectoredReadBatch batch,
            final List<? extends FileRange> ranges,
            final IntFunction<ByteBuffer> allocate,
            final Consumer<ByteBuffer> release) {

        for (FileRange range : ranges) {
            submitRangeRead(batch, range, allocate, release);
        }
    }

    /**
     * Merges close ranges and reads combined ranges in parallel.
     */
    private void readMergedRanges(
            final VectoredReadBatch batch,
            final int logicalRangeCount,
            final List<BmcCombinedFileRange> combinedRanges,
            final IntFunction<ByteBuffer> allocate,
            final Consumer<ByteBuffer> release) {

        int mergedCount = logicalRangeCount - combinedRanges.size();
        vectoredCombinedRanges.addAndGet(combinedRanges.size());
        vectoredRangesMerged.addAndGet(mergedCount);

        LOG.debug("Merged {} ranges into {} combined ranges", logicalRangeCount, combinedRanges.size());

        for (BmcCombinedFileRange combined : combinedRanges) {
            submitCombinedRangeRead(batch, combined, allocate, release);
        }
    }

    /**
     * Submits a single range read task to the executor.
     */
    private void submitRangeRead(
            final VectoredReadBatch batch,
            final FileRange range,
            final IntFunction<ByteBuffer> allocate,
            final Consumer<ByteBuffer> release) {

        if (asyncTransport != null) {
            submitAsyncRange(batch, new BmcCombinedFileRange(
                    range.getOffset(), range.getOffset() + range.getLength(), range), allocate, release);
            return;
        }

        PendingReadTask task = new PendingReadTask(batch, readTask -> {
            ByteBuffer buffer = null;
            try {
                checkIfVectoredIOStopped(batch);
                buffer = allocate.apply(range.getLength());
                if (buffer == null) {
                    throw new IOException("Buffer allocator returned null");
                }
                if (buffer.remaining() < range.getLength()) {
                    throw new IOException("Allocated buffer too small: " +
                            buffer.remaining() + " < required " + range.getLength());
                }

                final ByteBuffer destination = buffer;
                final int startPosition = destination.position();
                readWithRetries(batch, () -> batch.future(range).isDone(), () -> {
                    destination.position(startPosition);
                    readRangeData(batch, range.getOffset(), range.getLength(), destination);
                });
                checkIfVectoredIOStopped(batch);

                buffer.limit(buffer.position());
                buffer.position(startPosition);
                readTask.publishBuffer(range, buffer, release);
                // The completion job now owns the buffer until delivery or release.
                buffer = null;
            } catch (Throwable e) {
                handleRangeReadFailure(readTask, batch, range, buffer, release, e);
                if (e instanceof Error) {
                    throw (Error) e;
                }
            }
            return null;
        },
                readTask -> handleRangeReadFailure(
                        readTask, batch, range, null, release, createStoppedException()),
                (readTask, failure) -> handleRangeReadFailure(
                        readTask, batch, range, null, release, failure));

        enqueueReadTask(task);
    }

    /**
     * Submits a combined range read task to the executor. The response is streamed directly
     * into caller-owned buffers while unrequested gaps are drained through a bounded scratch
     * buffer. Futures are completed only after the full response has been consumed so a short
     * merged read still fails every underlying range.
     */
    private void submitCombinedRangeRead(
            final VectoredReadBatch batch,
            final BmcCombinedFileRange combined,
            final IntFunction<ByteBuffer> allocate,
            final Consumer<ByteBuffer> release) {

        if (asyncTransport != null) {
            submitAsyncRange(batch, combined, allocate, release);
            return;
        }

        PendingReadTask task = new PendingReadTask(batch, readTask -> {
            List<ByteBuffer> buffers = null;
            int allocationIndex = -1;
            try {
                checkIfVectoredIOStopped(batch);
                List<FileRange> underlyingRanges = combined.getUnderlying();
                buffers = new ArrayList<>(underlyingRanges.size());
                final int[] startPositions = new int[underlyingRanges.size()];
                for (int i = 0; i < underlyingRanges.size(); i++) {
                    allocationIndex = i;
                    checkIfVectoredIOStopped(batch);
                    FileRange underlying = underlyingRanges.get(i);
                    ByteBuffer buffer = allocate.apply(underlying.getLength());
                    if (buffer == null) {
                        throw new IOException("Buffer allocator returned null");
                    }
                    buffers.add(buffer);
                    if (buffer.remaining() < underlying.getLength()) {
                        throw new IOException("Allocated buffer too small: " +
                                buffer.remaining() + " < required " + underlying.getLength());
                    }
                    startPositions[i] = buffer.position();
                }
                allocationIndex = -1;

                final List<ByteBuffer> destinations = buffers;
                readWithRetries(batch,
                        () -> underlyingRanges.stream().allMatch(range -> batch.future(range).isDone()),
                        () -> {
                    for (int i = 0; i < destinations.size(); i++) {
                        destinations.get(i).position(startPositions[i]);
                    }
                    streamCombinedRangeData(batch, combined, destinations);
                });
                checkIfVectoredIOStopped(batch);
                vectoredBytesDiscarded.addAndGet(combined.getGapBytes());

                for (int i = 0; i < underlyingRanges.size(); i++) {
                    ByteBuffer buffer = buffers.get(i);
                    buffer.limit(buffer.position());
                    buffer.position(startPositions[i]);
                    readTask.publishBuffer(underlyingRanges.get(i), buffer, release);
                    // Never release a buffer owned by a previously queued completion job.
                    buffers.set(i, null);
                }
            } catch (Throwable e) {
                if (buffers != null) {
                    releaseBuffers(buffers, release);
                }
                if (allocationIndex >= 0) {
                    completeCombinedAllocationFailure(readTask, combined.getUnderlying(), allocationIndex, e);
                } else {
                    completeUnderlyingExceptionally(readTask, combined, e);
                }
                if (e instanceof Error) {
                    throw (Error) e;
                }
            }
            return null;
        },
                readTask -> completeUnderlyingExceptionally(readTask, combined, createStoppedException()),
                (readTask, failure) -> completeUnderlyingExceptionally(readTask, combined, failure));

        enqueueReadTask(task);
    }

    /**
     * Adds a task to this stream's bounded dispatcher. A queued task consumes no shared executor
     * thread; a slot is reserved immediately before submission and released before publication.
     */
    private void enqueueReadTask(PendingReadTask task) {
        task.batch.add(task);
        if (!task.isCancelled()) {
            dispatchQueue.add(task);
            dispatchPendingReads();
        }
    }

    /**
     * Submits at most {@code activeRangeReads} tasks from this stream to the shared executor.
     */
    private void dispatchPendingReads() {
        if (!dispatchInProgress.compareAndSet(false, true)) {
            return;
        }

        boolean rerun;
        try {
            while (activeReadTasks.get() < vectoredContext.getActiveRangeReads()) {
                PendingReadTask task = pollDispatchableTask();
                if (task == null) {
                    break;
                }

                activeReadTasks.incrementAndGet();
                try {
                    executor.execute(task);
                } catch (RejectedExecutionException e) {
                    // The task owns a slot, so failDispatch() triggers done(),
                    // releases that slot, and completes caller futures.
                    task.failDispatch(e);
                }
            }
        } finally {
            dispatchInProgress.set(false);
            rerun = activeReadTasks.get() < vectoredContext.getActiveRangeReads()
                    && !dispatchQueue.isEmpty();
        }

        // Close the enqueue/completion race where work arrived while this pump
        // owned dispatchInProgress but after it observed an empty queue.
        if (rerun) {
            dispatchPendingReads();
        }
    }

    private PendingReadTask pollDispatchableTask() {
        PendingReadTask task;
        while ((task = dispatchQueue.poll()) != null) {
            // Claiming and reserving are atomic with queued cancellation. This
            // prevents cancellation's done() callback from racing ahead of slot
            // reservation and leaking activeReadTasks.
            if (task.tryReserveSlot()) {
                return task;
            }
        }
        return null;
    }

    @FunctionalInterface
    private interface RangeTransfer {
        void read() throws IOException;
    }

    /**
     * Retries failures while consuming a response, independently of sequential stream state.
     * GET request exceptions remain governed by the SDK retry policy. Each attempt closes its
     * response before this loop resets the caller-owned buffers and opens another pinned GET.
     */
    private void readWithRetries(
            VectoredReadBatch batch, BooleanSupplier noRecipients, RangeTransfer transfer) throws IOException {
        ReadRetrySettings settings = vectoredRetrySettings;
        int failures = 0;
        while (true) {
            checkReadStopped(batch, noRecipients);
            try {
                transfer.read();
                return;
            } catch (IOException failure) {
                if (batch.stopped.get() || noRecipients.getAsBoolean()
                        || (failure instanceof InterruptedIOException
                            && !(failure instanceof SocketTimeoutException))
                        || failure instanceof BmcRemoteFileChangedException
                        || (readMaxRetries != -1 && failures >= readMaxRetries)) {
                    throw failure;
                }
                if (failures < Integer.MAX_VALUE) {
                    failures++;
                }
                waitForRetry(batch, noRecipients, settings.delayAfter(failures));
            }
        }
    }

    private void checkReadStopped(VectoredReadBatch batch, BooleanSupplier noRecipients)
            throws InterruptedIOException {
        checkIfVectoredIOStopped(batch);
        if (noRecipients.getAsBoolean()) {
            throw createStoppedException();
        }
    }

    private void waitForRetry(
            VectoredReadBatch batch, BooleanSupplier noRecipients, long delayMillis)
            throws InterruptedIOException {
        // The delay is validated by the base policy to fit in nanoseconds. Waiting on the batch
        // lets close/unbuffer wake retries immediately without interrupting a running HTTP call.
        long remainingNanos = delayMillis * 1_000_000L;
        final long started = System.nanoTime();
        synchronized (batch) {
            while (remainingNanos > 0) {
                checkReadStopped(batch, noRecipients);
                try {
                    long millis = remainingNanos / 1_000_000L;
                    int nanos = (int) (remainingNanos % 1_000_000L);
                    batch.wait(millis, nanos);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    InterruptedIOException failure = createStoppedException();
                    failure.initCause(interrupted);
                    throw failure;
                }
                remainingNanos = delayMillis * 1_000_000L - (System.nanoTime() - started);
            }
            checkReadStopped(batch, noRecipients);
        }
    }

    /**
     * Reads range data from OCI Object Storage into a ByteBuffer.
     *
     * @throws IOException if read fails or fewer bytes than expected are read
     */
    private void readRangeData(
            VectoredReadBatch batch, long offset, int length, ByteBuffer buffer) throws IOException {
        Range range = new Range(offset, offset + length - 1);
        GetObjectResponse response = getObjectForRange(batch, range, offset, length);

        int totalBytesRead = 0;
        try (InputStream is = response.getInputStream()) {
            if (vectoredContext.isChangeDetectionEnabled()) {
                verifyOrSetETag(batch, response.getETag(), offset, length);
            }
            byte[] temp = new byte[8192];
            int bytesRead;
            while ((bytesRead = is.read(temp)) != -1) {
                buffer.put(temp, 0, bytesRead);
                totalBytesRead += bytesRead;
                vectoredBytesRead.addAndGet(bytesRead);
            }
        }

        // Validate we read the expected number of bytes
        if (totalBytesRead != length) {
            throw new IOException("Short read: expected " + length + " bytes but got " + totalBytesRead +
                    " bytes for range [" + offset + ", " + (offset + length) + ")");
        }

        // Update statistics only on successful complete read
        statistics.incrementBytesRead(length);
    }

    /**
     * Streams one merged OCI response directly into its underlying destination buffers.
     */
    private void streamCombinedRangeData(
            VectoredReadBatch batch,
            BmcCombinedFileRange combined,
            List<ByteBuffer> buffers) throws IOException {
        long offset = combined.getOffset();
        int length = combined.getLength();
        Range range = new Range(offset, offset + length - 1);
        GetObjectResponse response = getObjectForRange(batch, range, offset, length);

        int totalBytesRead = 0;
        try (InputStream is = response.getInputStream()) {
            if (vectoredContext.isChangeDetectionEnabled()) {
                verifyOrSetETag(batch, response.getETag(), offset, length);
            }
            byte[] scratch = new byte[Math.min(length, MERGED_READ_SCRATCH_BUFFER_SIZE)];
            long nextOffset = offset;
            List<FileRange> underlyingRanges = combined.getUnderlying();
            for (int i = 0; i < underlyingRanges.size(); i++) {
                FileRange underlying = underlyingRanges.get(i);
                long gap = underlying.getOffset() - nextOffset;
                if (gap < 0 || gap > Integer.MAX_VALUE) {
                    throw new IOException("Invalid merged range layout before offset " +
                            underlying.getOffset() + ": gap=" + gap);
                }
                totalBytesRead = transferExactly(
                        is, null, (int) gap, scratch, totalBytesRead, length);
                totalBytesRead = transferExactly(
                        is, buffers.get(i), underlying.getLength(), scratch, totalBytesRead, length);
                nextOffset = underlying.getOffset() + underlying.getLength();
            }

            long trailingBytes = combined.getEnd() - nextOffset;
            if (trailingBytes < 0 || trailingBytes > Integer.MAX_VALUE) {
                throw new IOException("Invalid merged range trailing length: " + trailingBytes);
            }
            totalBytesRead = transferExactly(
                    is, null, (int) trailingBytes, scratch, totalBytesRead, length);
        }

        if (totalBytesRead != length) {
            throw new IOException("Unexpected merged response length: expected " + length +
                    " bytes but got " + totalBytesRead);
        }
        statistics.incrementBytesRead(length);
    }

    /**
     * Transfers exactly {@code length} bytes, either to a destination or to the discard sink.
     */
    private int transferExactly(
            InputStream input,
            ByteBuffer destination,
            int length,
            byte[] scratch,
            int totalBytesRead,
            int expectedBytes) throws IOException {
        int remaining = length;
        while (remaining > 0) {
            int bytesRead = input.read(scratch, 0, Math.min(remaining, scratch.length));
            if (bytesRead <= 0) {
                throw new IOException("Unexpected EOF: expected " + expectedBytes +
                        " bytes but got " + totalBytesRead);
            }
            if (destination != null) {
                destination.put(scratch, 0, bytesRead);
            }
            totalBytesRead += bytesRead;
            vectoredBytesRead.addAndGet(bytesRead);
            remaining -= bytesRead;
        }
        return totalBytesRead;
    }

    /**
     * Gets one range, conditionally pinned to the object version captured at open time.
     */
    private GetObjectResponse getObjectForRange(
            VectoredReadBatch batch, Range range, long offset, int length) throws IOException {
        GetObjectRequest.Builder builder = requestBuilder.get().range(range);
        String expectedETag = batch.expectedETag.get();
        if (vectoredContext.isChangeDetectionEnabled() && expectedETag != null) {
            builder.ifMatch(expectedETag);
        }

        GetObjectRequest request = builder
                .retryConfiguration(retryMetricsCollector.getRetryConfiguration())
                .build();
        com.oracle.bmc.http.client.RequestInterceptor existingCallback =
                request.getInvocationCallback();
        request.setInvocationCallback(httpRequest -> {
            if (existingCallback != null) {
                existingCallback.intercept(httpRequest);
            }
            if (com.oracle.bmc.http.client.Method.GET == httpRequest.method()) {
                // OCI SDK invokes this callback immediately before each transport
                // execution, so retries are counted as separate wire attempts.
                vectoredGetRequests.incrementAndGet();
                batch.wireAttempts.incrementAndGet();
            }
        });
        try {
            return objectStorage.getObject(request);
        } catch (BmcException e) {
            if (vectoredContext.isChangeDetectionEnabled()
                    && expectedETag != null
                    && e.getStatusCode() == 412) {
                changeDetectionViolations.incrementAndGet();
                batch.etagViolations.incrementAndGet();
                batch.stop();
                BmcRemoteFileChangedException changed = new BmcRemoteFileChangedException(
                        status.getPath(), expectedETag, offset, length, e);
                LOG.error(changed.getMessage());
                throw changed;
            }
            throw e;
        }
    }

    /**
     * Verifies that the ETag matches the expected value, or sets it if this is the first read.
     * This implements change detection to identify if the file was modified during reads.
     *
     * @param etag the ETag from the current response
     * @param offset the offset being read (for error messages)
     * @param length the length being read (for error messages)
     * @throws IOException if the file was modified (ETag mismatch)
     */
    private void verifyOrSetETag(
            VectoredReadBatch batch, String etag, long offset, int length) throws IOException {
        if (etag == null) {
            LOG.debug("No ETag in response, skipping change detection for range [{}, {})",
                    offset, offset + length);
            return;
        }

        String expected = batch.expectedETag.get();
        if (expected == null) {
            // First read - set the expected ETag
            if (batch.expectedETag.compareAndSet(null, etag)) {
                lastExpectedETag.set(etag);
                LOG.debug("Set expected ETag to {} for change detection", etag);
            } else {
                // Another thread set it first, verify against that
                expected = batch.expectedETag.get();
                if (!etag.equals(expected)) {
                    handleETagMismatch(batch, expected, etag, offset, length);
                }
            }
        } else if (!etag.equals(expected)) {
            handleETagMismatch(batch, expected, etag, offset, length);
        }
    }

    /**
     * Handles an ETag mismatch indicating the file was modified during reads.
     */
    private void handleETagMismatch(
            VectoredReadBatch batch, String expected, String actual, long offset, int length)
            throws IOException {
        changeDetectionViolations.incrementAndGet();
        batch.etagViolations.incrementAndGet();
        String message = String.format(
                "File modified during vectored read: ETag changed from %s to %s while reading range [%d, %d). " +
                "File: %s",
                expected, actual, offset, offset + length, status.getPath());
        LOG.error(message);
        batch.versionMismatch = new IOException(message);
        batch.stop();
        throw batch.versionMismatch;
    }

    /**
     * Handles failure for a single range read.
     */
    private void handleRangeReadFailure(
            PendingReadTask task,
            VectoredReadBatch batch,
            FileRange range,
            ByteBuffer buffer,
            Consumer<ByteBuffer> release,
            Throwable e) {

        batch.failure = asException(e);
        logRangeFailure(range.getOffset(), range.getLength(), e);

        if (buffer != null) {
            releaseBuffer(buffer, release);
        }

        // Sanitize exception to avoid leaking internal details
        IOException sanitized = sanitizeException(e, range.getOffset(), range.getLength());
        if (task != null) {
            task.publishFailure(range, sanitized);
        } else {
            batch.future(range).completeReadExceptionally(sanitized);
        }
    }

    /**
     * Sanitizes an exception to avoid leaking internal implementation details.
     * Preserves IOException types but wraps other exceptions.
     */
    private IOException sanitizeException(Throwable e, long offset, int length) {
        String message = String.format("Vectored read failed for range [%d, %d)", offset, offset + length);
        if (e instanceof InterruptedIOException || e instanceof InterruptedException) {
            InterruptedIOException interrupted = new InterruptedIOException(message);
            interrupted.initCause(e);
            return interrupted;
        } else if (e instanceof BmcRemoteFileChangedException) {
            return (BmcRemoteFileChangedException) e;
        } else if (e instanceof EOFException) {
            EOFException eof = new EOFException(message);
            eof.initCause(e);
            return eof;
        } else if (e instanceof IOException) {
            return new IOException(message, e);
        } else {
            return new IOException(message + ": " + e.getClass().getSimpleName(), e);
        }
    }

    /**
     * Completes all underlying ranges exceptionally after combined range failure.
     * Each underlying future receives a sanitised exception carrying its own
     * offset/length, so the disjoint and coalesced failure paths deliver the
     * same normalised exception types (IOException / EOFException /
     * InterruptedIOException).
     */
    private void completeUnderlyingExceptionally(
            PendingReadTask task,
            BmcCombinedFileRange combined,
            Throwable e) {

        VectoredReadBatch batch = task.batch;
        batch.failure = asException(e);
        if (isStopException(e)) {
            LOG.debug("Stopped combined range read: offset={}, length={}, underlyingCount={}, error={}",
                    combined.getOffset(), combined.getLength(),
                    combined.getUnderlyingCount(), e.getMessage());
        } else {
            LOG.error("Failed to read combined range: offset={}, length={}, underlyingCount={}, error={}",
                    combined.getOffset(), combined.getLength(),
                    combined.getUnderlyingCount(), e.getMessage(), e);
        }

        for (FileRange underlying : combined.getUnderlying()) {
            IOException sanitized = sanitizeException(e, underlying.getOffset(), underlying.getLength());
            task.publishFailure(underlying, sanitized);
        }
    }

    private void completeCombinedAllocationFailure(
            PendingReadTask task,
            List<FileRange> ranges,
            int failedIndex,
            Throwable allocationFailure) {
        task.batch.failure = asException(allocationFailure);
        for (int i = 0; i < ranges.size(); i++) {
            FileRange range = ranges.get(i);
            Throwable rangeFailure = i == failedIndex
                    ? allocationFailure
                    : new IOException(
                            "Combined range processing failed due to earlier allocation error",
                            allocationFailure);
            task.publishFailure(range,
                    sanitizeException(rangeFailure, range.getOffset(), range.getLength()));
        }
    }

    private void releaseBuffers(List<ByteBuffer> buffers, Consumer<ByteBuffer> release) {
        for (ByteBuffer buffer : buffers) {
            if (buffer != null) {
                releaseBuffer(buffer, release);
            }
        }
    }

    private void releaseBuffer(ByteBuffer buffer, Consumer<ByteBuffer> release) {
        try {
            release.accept(buffer);
        } catch (Throwable releaseError) {
            LOG.warn("Error releasing buffer: {}", releaseError.getMessage());
        }
    }

    /**
     * Completes all futures exceptionally (used for validation failures).
     */
    private void completeAllExceptionally(
            Map<FileRange, RangeReadFuture> futures, Exception failure) {
        for (RangeReadFuture future : futures.values()) {
            future.completeReadExceptionally(failure);
        }
    }

    private Map<FileRange, RangeReadFuture> initializeRangeFutures(
            List<? extends FileRange> ranges) throws IOException {
        Map<FileRange, RangeReadFuture> futures = new IdentityHashMap<>();
        try {
            for (FileRange range : ranges) {
                java.util.Objects.requireNonNull(range, "range");
                synchronized (range) {
                    CompletableFuture<ByteBuffer> existing = range.getData();
                    if (existing != null && !existing.isDone()) {
                        throw new IOException("FileRange is already associated with an in-flight vectored read");
                    }
                    RangeReadFuture future = new RangeReadFuture(vectoredReadExceptions);
                    range.setData(future);
                    futures.put(range, future);
                }
            }
        } catch (IOException | RuntimeException failure) {
            completeAllExceptionally(futures, failure);
            throw failure;
        }
        return futures;
    }

    private void submitAsyncRange(VectoredReadBatch batch, BmcCombinedFileRange combined,
            IntFunction<ByteBuffer> allocate, Consumer<ByteBuffer> release) {
        PendingReadTask task = new PendingReadTask(
                batch, ignored -> null, ignored -> { }, (ignored, failure) -> { });
        task.asyncRead = new AsyncRead(task, combined, allocate, release);
        enqueueReadTask(task);
    }

    /** One transport operation beneath the existing stream dispatcher and batch. */
    private final class AsyncRead {
        private final PendingReadTask task;
        private final BmcCombinedFileRange combined;
        private final IntFunction<ByteBuffer> allocate;
        private final Consumer<ByteBuffer> release;
        private final VectoredRangeReadTimings timings = new VectoredRangeReadTimings();
        private final ReadRetrySettings retrySettings = vectoredRetrySettings;
        private final long submitted = System.nanoTime();
        private CompletableFuture<?> admissionFuture;
        private CompletableFuture<Void> requestFuture;
        private Future<?> retryFuture;
        private BmcAsyncVectoredAdmissionController.Reservation reservation;
        private RangeTarget target;
        private RetryMetricsCollector collector;
        private Throwable cancellation;
        private boolean allocating;
        private boolean terminal;

        private AsyncRead(PendingReadTask task, BmcCombinedFileRange combined,
                IntFunction<ByteBuffer> allocate, Consumer<ByteBuffer> release) {
            this.task = task;
            this.combined = combined;
            this.allocate = allocate;
            this.release = release;
        }

        private void start() {
            CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> acquired;
            try {
                synchronized (this) {
                    if (terminal || cancellation != null || task.batch.stopped.get()) {
                        finishAsync(createStoppedException());
                        return;
                    }
                }
                acquired = asyncAdmission.acquire(combined.getLength());
                boolean cancel;
                synchronized (this) {
                    admissionFuture = acquired;
                    cancel = terminal || cancellation != null || task.batch.stopped.get();
                }
                acquired.whenComplete((granted, failure) -> {
                    if (failure != null) {
                        finishAsync(unwrap(failure));
                    } else {
                        boolean late;
                        synchronized (this) {
                            late = terminal || cancellation != null || task.batch.stopped.get();
                            if (!late) {
                                reservation = granted;
                            }
                        }
                        if (late) {
                            asyncAdmission.release(granted);
                            finishAsync(createStoppedException());
                        } else {
                            try {
                                executor.execute(this::allocateAndRead);
                            } catch (RejectedExecutionException rejected) {
                                finishAsync(rejected);
                            }
                        }
                    }
                });
                // Cancellation may win before acquire() publishes its future. Cancel after
                // publication so a newly queued request cannot retain admission.
                if (cancel) {
                    acquired.cancel(true);
                }
            } catch (Throwable failure) {
                finishAsync(failure);
            }
        }

        /** Claims allocator ownership before invoking caller-supplied allocation callbacks. */
        private void allocateAndRead() {
            synchronized (this) {
                if (terminal || cancellation != null || task.batch.stopped.get()) {
                    finishAsync(createStoppedException());
                    return;
                }
                allocating = true;
            }
            RangeTarget allocated = null;
            RetryMetricsCollector created = null;
            Throwable failure = null;
            long started = System.nanoTime();
            try {
                allocated = new RangeTarget(task.batch, combined, allocate, release);
                created = asyncRetryCollectors.get();
            } catch (Throwable allocationFailure) {
                failure = allocationFailure;
            } finally {
                timings.bufferAllocationNanos += System.nanoTime() - started;
                synchronized (this) {
                    target = allocated;
                    collector = created;
                    allocating = false;
                    if (cancellation != null || task.batch.stopped.get()) {
                        failure = cancellation != null ? cancellation : createStoppedException();
                    }
                }
            }
            if (failure != null) {
                finishAsync(failure);
                return;
            }
            RangeGetMetricsListener listener = getRangeGetMetricsListener();
            if (listener != null) {
                try {
                    listener.recordVectoredRangeQueueWait(
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - submitted));
                } catch (RuntimeException metricsFailure) {
                    LOG.warn("Unable to record vectored queue wait", metricsFailure);
                }
            }
            attempt(0);
        }

        private void attempt(int retries) {
            synchronized (this) {
                if (terminal || cancellation != null || task.batch.stopped.get()) {
                    finishAsync(createStoppedException());
                    return;
                }
            }
            CompletableFuture<Void> attempt;
            try {
                target.reset();
                GetObjectRequest.Builder builder = requestBuilder.get().range(new Range(
                        combined.getOffset(), combined.getEnd() - 1));
                String etag = task.batch.expectedETag.get();
                if (vectoredContext.isChangeDetectionEnabled() && etag != null) {
                    builder.ifMatch(etag);
                }
                attempt = java.util.Objects.requireNonNull(
                        asyncTransport.read(builder.build(), target, combined.getLength(), timings),
                        "Async range transport returned a null future");
            } catch (Throwable failure) {
                finishAsync(failure);
                return;
            }
            boolean cancel;
            synchronized (this) {
                requestFuture = attempt;
                cancel = terminal || cancellation != null || task.batch.stopped.get();
            }
            attempt.whenComplete((ignored, rawFailure) -> {
                if (rawFailure == null) {
                    finishAsync(null);
                    return;
                }
                Throwable failure = unwrap(rawFailure);
                boolean retry;
                synchronized (this) {
                    retry = !terminal && cancellation == null && !task.batch.stopped.get()
                            && (readMaxRetries == -1 || retries < readMaxRetries) && retryable(failure)
                            && combined.getUnderlying().stream().anyMatch(range -> !task.batch.future(range).isDone());
                    if (retry) {
                        collector.recordAsyncRetry(httpStatus(failure));
                    }
                }
                if (!retry) {
                    finishAsync(failure);
                    return;
                }
                try {
                    int nextRetry = retries < Integer.MAX_VALUE ? retries + 1 : Integer.MAX_VALUE;
                    Future<?> scheduled = asyncRetryScheduler.schedule(() -> attempt(nextRetry),
                            retryDelayMillis(failure, nextRetry, retrySettings), TimeUnit.MILLISECONDS);
                    boolean cancelRetry;
                    synchronized (this) {
                        retryFuture = scheduled;
                        cancelRetry = terminal || cancellation != null || task.batch.stopped.get();
                    }
                    if (cancelRetry) {
                        scheduled.cancel(false);
                    }
                } catch (RejectedExecutionException rejected) {
                    finishAsync(rejected);
                }
            });
            if (cancel) {
                attempt.cancel(true);
            }
        }

        private boolean cancel(Throwable failure) {
            if (task.batch.versionMismatch != null) {
                failure = task.batch.versionMismatch;
            }
            CompletableFuture<?> waiting;
            CompletableFuture<?> request;
            Future<?> retry;
            synchronized (this) {
                if (terminal || cancellation != null) {
                    return false;
                }
                cancellation = failure;
                task.batch.cancelled.incrementAndGet();
                waiting = admissionFuture;
                request = requestFuture;
                retry = retryFuture;
            }
            // CompletableFuture cancellation runs dependent callbacks inline. Keep every
            // external callback outside the execution monitor.
            if (waiting != null) {
                waiting.cancel(true);
            }
            if (request != null) {
                request.cancel(true);
            }
            if (retry != null) {
                retry.cancel(false);
            }
            finishAsync(failure);
            return true;
        }

        private void finishAsync(Throwable failure) {
            // Public futures and release/metrics callbacks may block. They must not run on
            // Netty's event loop or occupy the executor which starts subsequent range GETs.
            ForkJoinPool.commonPool().execute(() -> finish(failure));
        }

        private void finish(Throwable rawFailure) {
            RangeTarget completedTarget;
            BmcAsyncVectoredAdmissionController.Reservation held;
            RetryMetricsCollector completedCollector;
            Throwable failure = rawFailure;
            synchronized (this) {
                if (terminal) {
                    return;
                }
                if (cancellation != null) {
                    failure = cancellation;
                }
                if (failure == null && task.batch.stopped.get()) {
                    failure = createStoppedException();
                }
                // An allocator can ignore cancellation. It owns its buffers and admission
                // until it exits and publishes the target back to this operation.
                if (allocating) {
                    cancellation = failure != null ? failure : createStoppedException();
                    return;
                }
                terminal = true;
                completedTarget = target;
                held = reservation;
                reservation = null;
                completedCollector = collector;
            }
            if (httpStatus(failure) == 412) {
                failure = new BmcRemoteFileChangedException(status.getPath(),
                        task.batch.expectedETag.get(), combined.getOffset(), combined.getLength(), failure);
                changeDetectionViolations.incrementAndGet();
                task.batch.etagViolations.incrementAndGet();
                task.batch.versionMismatch = (IOException) failure;
                task.batch.stop();
            }
            if (completedTarget != null) {
                try {
                    completedTarget.seal(failure == null);
                } catch (IOException invalidResponse) {
                    failure = invalidResponse;
                }
                if (failure != null) {
                    completedTarget.releaseAll();
                }
            }
            if (failure instanceof AsyncQueueFullException || failure instanceof RejectedExecutionException) {
                task.batch.rejected.incrementAndGet();
            }
            if (failure != null) {
                task.batch.failure = asException(failure);
            }
            if (completedCollector != null) {
                try {
                    completedCollector.close();
                } catch (RuntimeException metricsFailure) {
                    LOG.warn("Unable to close async retry collector", metricsFailure);
                }
            }
            if (held != null) {
                asyncAdmission.release(held);
            }
            // Make capacity available before executing caller completion callbacks.
            task.releaseSlot();
            // Publish Hadoop byte statistics before completing caller futures, whose
            // callbacks may observe those statistics immediately.
            if (failure == null) {
                statistics.incrementBytesRead(combined.getLength());
                vectoredBytesRead.addAndGet(combined.getLength());
                vectoredBytesDiscarded.addAndGet(combined.getGapBytes());
            }
            recordAsyncRangeMetrics(submitted, failure == null ? combined.getLength() : 0,
                    asException(failure), completedCollector, timings);
            try {
                if (failure == null) {
                    completedTarget.publish(task);
                } else {
                    completeUnderlyingExceptionally(task, combined, asException(failure));
                }
            } finally {
                task.completeAsync();
            }
        }
    }

    /**
     * Chunk destination for the existing combined-range model; owns no planning policy.
     * Streams a physical response into per-logical-range buffers and discards only gaps.
     */
    private final class RangeTarget implements VectoredReadTarget {
        private final VectoredReadBatch batch;
        private final BmcCombinedFileRange combined;
        private final Consumer<ByteBuffer> release;
        private final List<ByteBuffer> buffers = new ArrayList<>();
        private final List<Integer> starts = new ArrayList<>();
        private int received;
        private int index;
        private boolean sealed;

        private RangeTarget(VectoredReadBatch batch, BmcCombinedFileRange combined,
                IntFunction<ByteBuffer> allocate, Consumer<ByteBuffer> release) throws IOException {
            this.batch = batch;
            this.combined = combined;
            this.release = release;
            try {
                for (FileRange range : combined.getUnderlying()) {
                    ByteBuffer buffer = allocate.apply(range.getLength());
                    if (buffer == null) {
                        throw new IOException("Buffer allocator returned null");
                    }
                    buffers.add(buffer);
                    starts.add(buffer.position());
                    if (buffer.remaining() < range.getLength()) {
                        throw new IOException("Allocated buffer too small");
                    }
                }
            } catch (Throwable failure) {
                releaseAll();
                throw failure;
            }
        }

        @Override
        public void requestDispatched() {
            vectoredGetRequests.incrementAndGet();
            batch.wireAttempts.incrementAndGet();
        }

        @Override
        public void responseETag(String eTag) throws IOException {
            if (vectoredContext.isChangeDetectionEnabled()) {
                verifyOrSetETag(batch, eTag, combined.getOffset(), combined.getLength());
            }
        }

        @Override
        public synchronized void reset() {
            if (sealed) {
                throw new IllegalStateException("Range target already complete");
            }
            received = 0;
            index = 0;
            for (int i = 0; i < buffers.size(); i++) {
                buffers.get(i).position(starts.get(i));
            }
        }

        @Override
        public synchronized int remaining() {
            return combined.getLength() - received;
        }

        @Override
        public synchronized void write(ByteBuffer source) throws IOException {
            if (sealed) {
                throw new IOException("Range target already complete");
            }
            if (source.remaining() > remaining()) {
                throw new IOException("Range response exceeds requested length");
            }
            while (source.hasRemaining()) {
                FileRange range = combined.getUnderlying().get(index);
                int start = Math.toIntExact(range.getOffset() - combined.getOffset());
                if (received < start) {
                    int skip = Math.min(source.remaining(), start - received);
                    source.position(source.position() + skip);
                    received += skip;
                } else {
                    ByteBuffer buffer = buffers.get(index);
                    int remaining = range.getLength() - (buffer.position() - starts.get(index));
                    int count = Math.min(source.remaining(), remaining);
                    int limit = source.limit();
                    source.limit(source.position() + count);
                    buffer.put(source);
                    source.limit(limit);
                    received += count;
                    if (count == remaining && index + 1 < buffers.size()) {
                        index++;
                    }
                }
            }
        }

        private synchronized void seal(boolean success) throws IOException {
            sealed = true;
            if (success && received != combined.getLength()) {
                throw new IOException("Unexpected EOF: expected " + combined.getLength() + " bytes but got " + received);
            }
        }

        private void publish(PendingReadTask task) {
            for (int i = 0; i < buffers.size(); i++) {
                ByteBuffer buffer = buffers.get(i);
                buffer.limit(buffer.position());
                buffer.position(starts.get(i));
                task.publishBuffer(combined.getUnderlying().get(i), buffer, release);
            }
        }

        private void releaseAll() {
            for (ByteBuffer buffer : buffers) {
                releaseBuffer(buffer, release);
            }
        }
    }

    private void recordBatchMetrics(VectoredReadBatch batch) {
        RangeGetMetricsListener listener = getRangeGetMetricsListener();
        if (listener == null || !batch.metricsRecorded.compareAndSet(false, true)) {
            return;
        }
        try {
            listener.recordVectoredBatchReadyTime(
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - batch.started), batch.failure);
            BmcAsyncVectoredAdmissionController.Snapshot snapshot =
                    asyncAdmission == null ? null : asyncAdmission.snapshot();
            listener.recordVectoredBatchStats(batch.futures.size(), batch.physicalReads,
                    Math.max(0, batch.incomingNonEmptyRanges - batch.physicalReads), batch.logicalBytes,
                    batch.physicalBytes, batch.physicalBytes - batch.logicalBytes,
                    batch.wireAttempts.get(), batch.rejected.get(), batch.cancelled.get(),
                    batch.etagViolations.get(), snapshot == null ? 0 : snapshot.activeRequests,
                    snapshot == null ? 0 : snapshot.pendingRequests,
                    snapshot == null ? 0 : snapshot.pendingHighWaterMark,
                    snapshot == null ? 0 : snapshot.activeBytes);
        } catch (RuntimeException metricsFailure) {
            LOG.warn("Unable to record vectored batch metrics", metricsFailure);
        }
    }

    private void recordAsyncRangeMetrics(long started, long bytes, Exception failure,
            RetryMetricsCollector collector, VectoredRangeReadTimings timings) {
        RangeGetMetricsListener listener = getRangeGetMetricsListener();
        if (listener == null) {
            return;
        }
        int attempts = collector == null ? 0 : collector.getAttemptCount();
        int retry503 = collector == null ? 0 : collector.getRetry503Count();
        int retry429 = collector == null ? 0 : collector.getRetry429Count();
        try {
            listener.recordVectoredRangeGet(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    bytes, failure, attempts, retry503, retry429);
            listener.recordVectoredRangePhaseTimes(timings.getObjectMillis(), timings.responseReadMillis(),
                    timings.bufferCopyMillis(), timings.bufferAllocationMillis(), failure, attempts, retry503, retry429);
            if (timings.requestSigningMeasured) {
                listener.recordVectoredRequestSigningTime(
                        timings.requestSigningMillis(), failure, attempts, retry503, retry429);
            }
        } catch (RuntimeException metricsFailure) {
            LOG.warn("Unable to record async range metrics", metricsFailure);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        while ((failure instanceof CompletionException || failure instanceof java.util.concurrent.ExecutionException)
                && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure;
    }

    private static Exception asException(Throwable failure) {
        return failure == null ? null : failure instanceof Exception
                ? (Exception) failure : new IOException("Async range GET failed", failure);
    }

    private static int httpStatus(Throwable failure) {
        return failure instanceof OciNettyRangeGetTransport.RangeGetStatusException
                ? ((OciNettyRangeGetTransport.RangeGetStatusException) failure).getStatusCode()
                : failure instanceof BmcException ? ((BmcException) failure).getStatusCode() : 0;
    }

    private static boolean retryable(Throwable failure) {
        if (failure instanceof CancellationException || failure instanceof InterruptedIOException
                || failure instanceof AsyncQueueFullException || failure instanceof BmcRemoteFileChangedException) {
            return false;
        }
        int status = httpStatus(failure);
        return (status == 0 && failure instanceof IOException) || status == 429
                || status == 500 || status == 502 || status == 503 || status == 504;
    }

    private static long retryDelayMillis(Throwable failure, int failures, ReadRetrySettings settings) {
        if (failure instanceof OciNettyRangeGetTransport.RangeGetStatusException) {
            long retryAfter = ((OciNettyRangeGetTransport.RangeGetStatusException) failure).getRetryAfterMillis();
            if (retryAfter >= 0) {
                return Math.min(retryAfter, 30_000L);
            }
        }
        return settings.delayAfter(failures);
    }

    private void logRangeFailure(long offset, int length, Throwable e) {
        if (isStopException(e)) {
            LOG.debug("Stopped range read: offset={}, length={}, error={}",
                    offset, length, e.getMessage());
        } else {
            LOG.error("Failed to read range: offset={}, length={}, error={}",
                    offset, length, e.getMessage(), e);
        }
    }

    private boolean isStopException(Throwable e) {
        return e instanceof InterruptedIOException && STOPPED_MESSAGE.equals(e.getMessage());
    }

    private InterruptedIOException createStoppedException() {
        return new InterruptedIOException(STOPPED_MESSAGE);
    }

    private void cancelActiveBatches() {
        for (VectoredReadBatch batch : activeBatches) {
            batch.stop();
        }
    }

    /**
     * Checks if vectored IO operations have been stopped.
     *
     * @throws InterruptedIOException if operations have been stopped
     */
    private void checkIfVectoredIOStopped(VectoredReadBatch batch) throws InterruptedIOException {
        if (batch.stopped.get()) {
            throw createStoppedException();
        }
    }

    /**
     * Signals that the stream should stop any in-progress vectored IO operations.
     * Called by unbuffer() to enable graceful cancellation.
     */
    @Override
    public void unbuffer() {
        LOG.debug("Unbuffer called, stopping vectored IO operations");
        cancelActiveBatches();
        super.unbuffer();
    }

    /**
     * Closes the stream and stops any in-progress vectored IO operations.
     */
    @Override
    public synchronized void close() throws IOException {
        if (!closed) {
            LOG.debug("Closing BmcVectoredFSInputStream, stats: operations={}, rangesRequested={}, " +
                            "rangesMerged={}, bytesDiscarded={}, changeDetectionViolations={}, exceptions={}",
                    vectoredReadOperations.get(), vectoredRangesRequested.get(),
                    vectoredRangesMerged.get(), vectoredBytesDiscarded.get(),
                    changeDetectionViolations.get(), vectoredReadExceptions.get());

            cancelActiveBatches();
            super.close();
        }
    }

    // ========== Statistics Getters ==========

    /**
     * Returns the number of vectored read operations performed.
     */
    public long getVectoredReadOperations() {
        return vectoredReadOperations.get();
    }

    /**
     * Returns the total number of ranges requested.
     */
    public long getVectoredRangesRequested() {
        return vectoredRangesRequested.get();
    }

    /**
     * Returns the number of ranges eliminated by merging.
     */
    public long getVectoredRangesMerged() {
        return vectoredRangesMerged.get();
    }

    /**
     * Returns the number of gap bytes read but discarded.
     */
    public long getVectoredBytesDiscarded() {
        return vectoredBytesDiscarded.get();
    }

    @Override
    public long getVectoredGetRequests() {
        return vectoredGetRequests.get();
    }

    @Override
    public long getVectoredBytesRead() {
        return vectoredBytesRead.get();
    }

    /**
     * Returns the number of change detection violations (file modified during read).
     */
    public long getChangeDetectionViolations() {
        return changeDetectionViolations.get();
    }

    @Override
    public long getVectoredReadExceptions() {
        return vectoredReadExceptions.get();
    }

    /**
     * Returns the current expected ETag for change detection, or null if not yet set.
     */
    public String getExpectedETag() {
        return lastExpectedETag.get();
    }

    /**
     * Resets the diagnostic ETag to the version captured when the stream was opened.
     * A stream never switches to a newer object version after it has been opened.
     */
    public void resetChangeDetection() {
        lastExpectedETag.set(vectoredContext.isChangeDetectionEnabled() ? openETag : null);
        LOG.debug("Reset change detection state");
    }

    @Override
    public String toString() {
        return "BmcVectoredFSInputStream{" +
                "path=" + status.getPath() +
                ", vectoredOps=" + vectoredReadOperations.get() +
                ", rangesRequested=" + vectoredRangesRequested.get() +
                ", rangesMerged=" + vectoredRangesMerged.get() +
                ", changeDetectionViolations=" + changeDetectionViolations.get() +
                ", etag=" + lastExpectedETag.get() +
                '}';
    }
}
