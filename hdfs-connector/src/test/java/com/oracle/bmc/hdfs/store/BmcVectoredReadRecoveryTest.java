/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.*;

/** Regression coverage for ownership and response-body recovery across async vectored reads. */
public class BmcVectoredReadRecoveryTest {
    private ObjectStorage storage;
    private ExecutorService executor;
    private final List<BmcVectoredFSInputStream> streams = new ArrayList<>();

    @Before
    public void setUp() {
        storage = mock(ObjectStorage.class);
        executor = Executors.newFixedThreadPool(2);
    }

    @After
    public void tearDown() throws Exception {
        for (BmcVectoredFSInputStream stream : streams) {
            stream.close();
        }
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }

    private BmcVectoredFSInputStream stream(int retries, int mergeGap, long delay) {
        RetryMetricsCollector collector = mock(RetryMetricsCollector.class);
        BmcVectoredFSInputStream stream = new BmcVectoredFSInputStream(storage,
                new FileStatus(10000, false, 1, 4096, 0, new Path("/test")),
                () -> GetObjectRequest.builder().namespaceName("ns").bucketName("bucket").objectName("test"),
                retries, new FileSystem.Statistics("oci"), executor,
                VectoredReadContext.builder().minSeekForVectorReads(mergeGap).activeRangeReads(2).build(),
                collector);
        Configuration conf = new Configuration(false);
        conf.setLong(BmcProperties.READ_RETRY_DELAY_MILLIS.getPropertyName(), delay);
        conf.setLong(BmcProperties.READ_RETRY_JITTER_MILLIS.getPropertyName(), 0);
        stream.configureReadRetries(new BmcPropertyAccessor(conf, ""));
        streams.add(stream);
        return stream;
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertTrue("Timed out waiting for test coordination", latch.await(5, TimeUnit.SECONDS));
    }

    private static Throwable failure(CompletableFuture<ByteBuffer> future) throws Exception {
        try {
            future.get(5, TimeUnit.SECONDS);
            throw new AssertionError("Expected failed future");
        } catch (ExecutionException e) {
            return e.getCause();
        }
    }

    private static void assertCause(Throwable failure, Class<? extends Throwable> type) {
        while (failure != null && !type.isInstance(failure)) {
            failure = failure.getCause();
        }
        assertNotNull("Missing cause " + type.getName(), failure);
    }

    private static GetObjectResponse response(GetObjectRequest request, String etag,
            AtomicInteger closed, boolean failBody) {
        return response(request, etag, closed, failBody ? 1 : -1);
    }

    private static GetObjectResponse response(GetObjectRequest request, String etag,
            AtomicInteger closed, int failAfterBytes) {
        int start = request.getRange().getStartByte().intValue();
        int length = (int) (request.getRange().getEndByte() - start + 1);
        return GetObjectResponse.builder().eTag(etag).contentLength((long) length)
                .inputStream(new InputStream() {
                    private int position;
                    @Override
                    public int read() throws IOException {
                        if (failAfterBytes >= 0 && position >= failAfterBytes) {
                            throw new IOException("transient body failure");
                        }
                        return position == length ? -1 : (start + position++) & 255;
                    }
                    @Override
                    public int read(byte[] bytes, int offset, int count) throws IOException {
                        if (count == 0) {
                            return 0;
                        }
                        if (failAfterBytes >= 0 && position >= failAfterBytes) {
                            throw new IOException("transient body failure");
                        }
                        if (position == length) {
                            return -1;
                        }
                        int n = Math.min(count, length - position);
                        if (failAfterBytes >= 0) {
                            n = Math.min(n, failAfterBytes - position);
                        }
                        for (int i = 0; i < n; i++) {
                            bytes[offset + i] = (byte) (start + position++);
                        }
                        return n;
                    }
                    @Override
                    public void close() {
                        closed.incrementAndGet();
                    }
                }).build();
    }

    @Test
    public void allocatorErrorCompletesSingleAndMergedFuturesAndReleasesPriorBuffers() throws Exception {
        for (boolean merged : new boolean[] {false, true}) {
            reset(storage);
            BmcVectoredFSInputStream stream = stream(2, merged ? 100 : 0, 1);
            List<FileRange> ranges = merged
                    ? Arrays.asList(FileRange.createFileRange(0, 4), FileRange.createFileRange(8, 4))
                    : Collections.singletonList(FileRange.createFileRange(0, 4));
            AtomicInteger allocations = new AtomicInteger();
            AtomicInteger releases = new AtomicInteger();
            stream.readVectored(ranges, length -> {
                if (!merged || allocations.incrementAndGet() == 2) {
                    throw new OutOfMemoryError("direct buffer capacity exhausted");
                }
                return ByteBuffer.allocateDirect(length);
            }, buffer -> releases.incrementAndGet());
            for (FileRange range : ranges) {
                assertCause(failure(range.getData()), OutOfMemoryError.class);
            }
            stream.close();
            assertEquals(merged ? 1 : 0, releases.get());
        }
        verify(storage, never()).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void zeroLengthAllocationErrorDoesNotOrphanOtherRanges() throws Exception {
        AtomicInteger closed = new AtomicInteger();
        when(storage.getObject(any(GetObjectRequest.class)))
                .thenAnswer(i -> response((GetObjectRequest) i.getArguments()[0], "v1", closed, false));
        FileRange empty = FileRange.createFileRange(0, 0);
        FileRange normal = FileRange.createFileRange(10, 4);
        stream(0, 0, 1).readVectored(Arrays.asList(empty, normal), length -> {
            if (length == 0) {
                throw new OutOfMemoryError("empty allocation failed");
            }
            return ByteBuffer.allocate(length);
        });
        assertCause(failure(empty.getData()), OutOfMemoryError.class);
        assertEquals(4, normal.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(1, closed.get());
    }

    @Test
    public void cancellationReleasesSingleResultAndCannotCompleteReplacementFuture() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch allowFirst = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        CountDownLatch allowSecond = new CountDownLatch(1);
        CountDownLatch released = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger releases = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
            if (calls.incrementAndGet() == 1) {
                firstStarted.countDown();
                await(allowFirst);
            } else {
                secondStarted.countDown();
                await(allowSecond);
            }
            return response((GetObjectRequest) i.getArguments()[0], "v1", closed, false);
        });
        BmcVectoredFSInputStream stream = stream(0, 0, 1);
        FileRange range = FileRange.createFileRange(0, 4);
        try {
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate, buffer -> {
                releases.incrementAndGet();
                released.countDown();
            });
            await(firstStarted);
            CompletableFuture<ByteBuffer> original = range.getData();
            assertTrue(original.cancel(false));
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocateDirect);
            CompletableFuture<ByteBuffer> replacement = range.getData();
            await(secondStarted);
            allowFirst.countDown();
            await(released);
            assertFalse("Old worker completed replacement future", replacement.isDone());
            allowSecond.countDown();
            assertTrue(replacement.get(5, TimeUnit.SECONDS).isDirect());
            assertTrue(original.isCancelled());
            assertEquals(1, releases.get());
            assertEquals(2, closed.get());
        } finally {
            allowFirst.countDown();
            allowSecond.countDown();
        }
    }

    @Test
    public void zeroLengthCancelledPublicationReleasesItsBuffer() throws Exception {
        BmcVectoredFSInputStream stream = stream(0, 0, 1);
        FileRange range = FileRange.createFileRange(0, 0);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), length -> {
            range.getData().cancel(false);
            return ByteBuffer.allocateDirect(length);
        }, buffer -> releases.incrementAndGet());
        assertEquals(1, releases.get());
        verify(storage, never()).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void concurrentUnpinnedETagMismatchClosesResponsesForBothPlans() throws Exception {
        for (boolean merged : new boolean[] {false, true}) {
            reset(storage);
            CountDownLatch bothRequested = new CountDownLatch(2);
            CountDownLatch firstBodyClosed = new CountDownLatch(1);
            AtomicInteger closed = new AtomicInteger();
            AtomicInteger calls = new AtomicInteger();
            when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
                GetObjectRequest request = (GetObjectRequest) i.getArguments()[0];
                assertNull("Both GETs must precede initial ETag selection", request.getIfMatch());
                int number = calls.incrementAndGet();
                bothRequested.countDown();
                await(bothRequested);
                if (number == 2) {
                    await(firstBodyClosed);
                }
                GetObjectResponse result = response(request, number == 1 ? "v1" : "v2", closed, false);
                InputStream body = result.getInputStream();
                return GetObjectResponse.builder().eTag(result.getETag()).contentLength(result.getContentLength())
                        .inputStream(new java.io.FilterInputStream(body) {
                            @Override
                            public void close() throws IOException {
                                super.close();
                                if (number == 1) {
                                    firstBodyClosed.countDown();
                                }
                            }
                        }).build();
            });
            List<FileRange> ranges = merged
                    ? Arrays.asList(FileRange.createFileRange(0, 4), FileRange.createFileRange(8, 4),
                            FileRange.createFileRange(1000, 4), FileRange.createFileRange(1008, 4))
                    : Arrays.asList(FileRange.createFileRange(0, 4), FileRange.createFileRange(1000, 4));
            stream(3, merged ? 100 : 0, 1).readVectored(ranges, ByteBuffer::allocate);
            int failures = 0;
            for (FileRange range : ranges) {
                try {
                    range.getData().get(5, TimeUnit.SECONDS);
                } catch (ExecutionException expected) {
                    failures++;
                }
            }
            assertTrue("Expected rejected object version", failures > 0);
            assertEquals("Every acquired response must close", 2, closed.get());
            assertEquals("Integrity failure must not retry", 2, calls.get());
        }
    }

    @Test
    public void partialBodyFailureRetriesWithoutCorruptingSingleOrMergedBuffers() throws Exception {
        for (boolean merged : new boolean[] {false, true}) {
            reset(storage);
            AtomicInteger calls = new AtomicInteger();
            AtomicInteger closed = new AtomicInteger();
            when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
                GetObjectRequest request = (GetObjectRequest) i.getArguments()[0];
                boolean first = calls.incrementAndGet() == 1;
                assertEquals(first ? null : "v1", request.getIfMatch());
                return response(request, "v1", closed, first);
            });
            BmcVectoredFSInputStream stream = stream(2, merged ? 100 : 0, 1);
            List<FileRange> ranges = merged
                    ? Arrays.asList(FileRange.createFileRange(0, 4), FileRange.createFileRange(8, 4))
                    : Collections.singletonList(FileRange.createFileRange(0, 4));
            stream.readVectored(ranges, ByteBuffer::allocateDirect);
            for (FileRange range : ranges) {
                ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                assertEquals(range.getLength(), result.remaining());
                for (int index = 0; result.hasRemaining(); index++) {
                    assertEquals((byte) (range.getOffset() + index), result.get());
                }
            }
            assertEquals(2, calls.get());
            assertEquals(2, closed.get());
        }
    }

    @Test
    public void mergedRetryResetsBuffersAfterFailuresInsideDataGapAndLaterData() throws Exception {
        for (int failAfter : new int[] {2, 6, 10}) {
            reset(storage);
            AtomicInteger calls = new AtomicInteger();
            AtomicInteger closed = new AtomicInteger();
            when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
                boolean first = calls.incrementAndGet() == 1;
                return response((GetObjectRequest) i.getArguments()[0], "v1", closed,
                        first ? failAfter : -1);
            });
            List<FileRange> ranges = Arrays.asList(
                    FileRange.createFileRange(0, 4), FileRange.createFileRange(8, 4));
            stream(2, 100, 1).readVectored(ranges, ByteBuffer::allocate);
            for (FileRange range : ranges) {
                ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                assertEquals(4, result.remaining());
                for (int index = 0; result.hasRemaining(); index++) {
                    assertEquals((byte) (range.getOffset() + index), result.get());
                }
            }
            assertEquals(2, calls.get());
            assertEquals(2, closed.get());
        }
    }

    @Test
    public void exhaustedBodyRetriesCloseEveryAttemptAndReleaseEveryBuffer() throws Exception {
        for (boolean merged : new boolean[] {false, true}) {
            reset(storage);
            AtomicInteger calls = new AtomicInteger();
            AtomicInteger closed = new AtomicInteger();
            AtomicInteger released = new AtomicInteger();
            when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
                calls.incrementAndGet();
                return response((GetObjectRequest) i.getArguments()[0], "v1", closed, true);
            });
            List<FileRange> ranges = merged
                    ? Arrays.asList(FileRange.createFileRange(0, 4), FileRange.createFileRange(8, 4))
                    : Collections.singletonList(FileRange.createFileRange(0, 4));
            stream(2, merged ? 100 : 0, 1).readVectored(ranges,
                    ByteBuffer::allocateDirect, buffer -> released.incrementAndGet());
            for (FileRange range : ranges) {
                assertCause(failure(range.getData()), IOException.class);
            }
            assertEquals(3, calls.get());
            assertEquals(3, closed.get());
            assertEquals(ranges.size(), released.get());
        }
    }

    @Test
    public void closingDuringInfiniteRetryBackoffWakesPendingFuture() throws Exception {
        assertBackoffCancelled(false);
    }

    @Test
    public void cancellingResultDuringRetryBackoffStopsFurtherGets() throws Exception {
        assertBackoffCancelled(true);
    }

    private void assertBackoffCancelled(boolean cancelFuture) throws Exception {
        CountDownLatch bodyClosed = new CountDownLatch(1);
        CountDownLatch bufferReleased = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
            calls.incrementAndGet();
            return GetObjectResponse.builder().eTag("v1").inputStream(new InputStream() {
                @Override
                public int read() throws IOException {
                    throw new IOException("failed body");
                }
                @Override
                public void close() {
                    bodyClosed.countDown();
                }
            }).build();
        });
        BmcVectoredFSInputStream stream = stream(-1, 0, 60000);
        FileRange range = FileRange.createFileRange(0, 4);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                buffer -> bufferReleased.countDown());
        await(bodyClosed);
        if (cancelFuture) {
            range.getData().cancel(false);
        } else {
            stream.close();
            assertCause(failure(range.getData()), InterruptedIOException.class);
        }
        await(bufferReleased);
        assertEquals(1, calls.get());
    }

    @Test
    public void socketTimeoutIsRetryableButSdkRequestFailuresAreNotRetriedAgain() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(i -> {
            if (calls.incrementAndGet() == 1) {
                return GetObjectResponse.builder().eTag("v1").inputStream(new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new SocketTimeoutException("response timeout");
                    }
                    @Override
                    public void close() {
                        closed.incrementAndGet();
                    }
                }).build();
            }
            return response((GetObjectRequest) i.getArguments()[0], "v1", closed, false);
        });
        FileRange range = FileRange.createFileRange(0, 4);
        stream(2, 0, 1).readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertEquals(4, range.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(2, calls.get());
        assertEquals(2, closed.get());

        reset(storage);
        when(storage.getObject(any(GetObjectRequest.class)))
                .thenThrow(new BmcException(503, "ServiceUnavailable", "SDK retries exhausted", "request"));
        FileRange requestFailure = FileRange.createFileRange(0, 4);
        stream(2, 0, 1).readVectored(Collections.singletonList(requestFailure), ByteBuffer::allocate);
        assertCause(failure(requestFailure.getData()), BmcException.class);
        verify(storage, times(1)).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void overflowingRangeFailsBeforeAllocationOrGet() throws Exception {
        FileRange range = FileRange.createFileRange(Long.MAX_VALUE - 1, 4);
        AtomicInteger allocated = new AtomicInteger();
        try {
            stream(0, 0, 1).readVectored(Collections.singletonList(range), length -> {
                allocated.incrementAndGet();
                return ByteBuffer.allocate(length);
            });
            fail("Expected early EOF");
        } catch (EOFException expected) {
            assertCause(failure(range.getData()), EOFException.class);
        }
        assertEquals(0, allocated.get());
        verify(storage, never()).getObject(any(GetObjectRequest.class));
    }
}
