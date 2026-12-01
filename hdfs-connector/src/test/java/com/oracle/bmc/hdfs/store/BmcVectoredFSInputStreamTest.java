/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import org.apache.hadoop.conf.Configuration;
import com.oracle.bmc.http.client.HttpRequest;
import com.oracle.bmc.http.client.Method;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_EXCEPTIONS;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_VECTORED_COMBINED_RANGES;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_VECTORED_INCOMING_RANGES;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_VECTORED_OPERATIONS;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_VECTORED_READ_BYTES_DISCARDED;

/**
 * Unit tests for {@link BmcVectoredFSInputStream}.
 */
public class BmcVectoredFSInputStreamTest {

    private static final long FILE_LENGTH = 10 * 1024 * 1024;  // 10 MB
    private static final byte[] TEST_DATA = createTestData();

    @Mock
    private ObjectStorage objectStorage;

    private FileSystem.Statistics statistics;

    @Mock
    private RetryMetricsCollector retryMetricsCollector;

    private ExecutorService executor;
    private FileStatus fileStatus;
    private Supplier<GetObjectRequest.Builder> requestBuilder;
    private BmcVectoredFSInputStream stream;

    private static byte[] createTestData() {
        byte[] data = new byte[(int) FILE_LENGTH];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i % 256);
        }
        return data;
    }

    @Before
    public void setUp() throws Exception {
        MockitoAnnotations.initMocks(this);

        executor = Executors.newFixedThreadPool(4);
        statistics = new FileSystem.Statistics("oci");
        fileStatus = new FileStatus(FILE_LENGTH, false, 1, 128 * 1024 * 1024,
                System.currentTimeMillis(), new Path("/test/file.parquet"));

        requestBuilder = () -> GetObjectRequest.builder()
                .namespaceName("namespace")
                .bucketName("bucket")
                .objectName("test/file.parquet");

        // Mock the OCI client to return test data for range requests
        when(objectStorage.getObject(any(GetObjectRequest.class)))
                .thenAnswer(new Answer<GetObjectResponse>() {
                    @Override
                    public GetObjectResponse answer(InvocationOnMock invocation) {
                        GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                        invokeHttpRequestCallback(request);
                        Range range = request.getRange();

                        int start = range.getStartByte().intValue();
                        int end = range.getEndByte() != null ?
                                range.getEndByte().intValue() + 1 : (int) FILE_LENGTH;
                        int length = end - start;

                        byte[] rangeData = Arrays.copyOfRange(TEST_DATA, start, end);

                        return GetObjectResponse.builder()
                                .contentLength((long) length)
                                .inputStream(new ByteArrayInputStream(rangeData))
                                .build();
                    }
                });

        when(retryMetricsCollector.getRetryConfiguration()).thenReturn(null);

        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(128 * 1024)  // 128 KB
                .maxReadSizeForVectorReads(2 * 1024 * 1024)  // 2 MB
                .activeRangeReads(4)
                .build();

        stream = new BmcVectoredFSInputStream(
                objectStorage,
                fileStatus,
                requestBuilder,
                3,
                statistics,
                executor,
                context,
                retryMetricsCollector);
        configureFastRetries(stream);
    }

    @Test
    public void testReadVectored_singleRange() throws Exception {
        FileRange range = FileRange.createFileRange(0, 1000);
        List<FileRange> ranges = Collections.singletonList(range);

        stream.readVectored(ranges, ByteBuffer::allocate);

        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertNotNull(result);
        assertEquals(1000, result.remaining());

        byte[] expected = Arrays.copyOfRange(TEST_DATA, 0, 1000);
        byte[] actual = new byte[1000];
        result.get(actual);
        assertArrayEquals(expected, actual);

        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(1, stream.getVectoredRangesRequested());
    }

    @Test
    public void testAdvertisesConfiguredVectoredReadCapabilities() throws Exception {
        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(0)
                .maxReadSizeForVectorReads(3 * 1024 * 1024)
                .activeRangeReads(2)
                .build();
        BmcVectoredFSInputStream configuredStream = createStream(executor, context);

        try {
            assertEquals(0, configuredStream.minSeekForVectorReads());
            assertEquals(3 * 1024 * 1024, configuredStream.maxReadSizeForVectorReads());
            assertTrue(configuredStream.hasCapability(StreamCapabilities.VECTOREDIO));
            assertTrue(configuredStream.hasCapability(
                    StreamCapabilities.VECTOREDIO.toUpperCase(java.util.Locale.ROOT)));
            assertTrue(configuredStream.hasCapability(StreamCapabilities.UNBUFFER));
            assertFalse(configuredStream.hasCapability("unknown"));
            assertFalse(configuredStream.hasCapability(null));
        } finally {
            configuredStream.close();
        }
    }

    @Test
    public void testReadVectored_multipleDisjointRanges() throws Exception {
        // Ranges far apart (> 128KB gaps) - should not be merged
        FileRange range1 = FileRange.createFileRange(0, 1000);
        FileRange range2 = FileRange.createFileRange(200000, 1000);  // 200KB apart
        FileRange range3 = FileRange.createFileRange(500000, 1000);  // 300KB apart

        List<FileRange> ranges = Arrays.asList(range1, range2, range3);

        stream.readVectored(ranges, ByteBuffer::allocate);

        // Wait for all to complete
        for (FileRange range : ranges) {
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertEquals(1000, result.remaining());

            byte[] expected = Arrays.copyOfRange(TEST_DATA,
                    (int) range.getOffset(), (int) range.getOffset() + 1000);
            byte[] actual = new byte[1000];
            result.get(actual);
            assertArrayEquals(expected, actual);
        }

        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(3, stream.getVectoredRangesRequested());
        assertEquals(0, stream.getVectoredRangesMerged());  // No merging for disjoint
    }

    @Test
    public void testReadVectored_closeRangesMerged() throws Exception {
        // Ranges close together (< 128KB gaps) - should be merged
        FileRange range1 = FileRange.createFileRange(0, 1000);
        FileRange range2 = FileRange.createFileRange(1500, 1000);  // 500 byte gap
        FileRange range3 = FileRange.createFileRange(3000, 1000);  // 500 byte gap

        List<FileRange> ranges = Arrays.asList(range1, range2, range3);

        stream.readVectored(ranges, ByteBuffer::allocate);

        // Wait for all to complete
        for (FileRange range : ranges) {
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertEquals(1000, result.remaining());

            byte[] expected = Arrays.copyOfRange(TEST_DATA,
                    (int) range.getOffset(), (int) range.getOffset() + 1000);
            byte[] actual = new byte[1000];
            result.get(actual);
            assertArrayEquals(expected, actual);
        }

        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(3, stream.getVectoredRangesRequested());
        assertTrue(stream.getVectoredRangesMerged() > 0);  // Some merging occurred
    }

    @Test
    public void testReadVectored_emptyRanges() throws Exception {
        List<FileRange> ranges = Collections.emptyList();
        stream.readVectored(ranges, ByteBuffer::allocate);
        // Should complete without error
    }

    @Test
    public void testSdkPreservesAllocatorWindowForSingleAndMergedReadsIncludingRetry() throws Exception {
        for (boolean direct : new boolean[] {false, true}) {
            for (boolean merged : new boolean[] {false, true}) {
                for (boolean retry : new boolean[] {false, true}) {
                    AtomicInteger attempts = new AtomicInteger();
                    doAnswer(call -> {
                        GetObjectRequest request = (GetObjectRequest) call.getArguments()[0];
                        invokeHttpRequestCallback(request);
                        int start = request.getRange().getStartByte().intValue();
                        int end = request.getRange().getEndByte().intValue() + 1;
                        boolean shortResponse = attempts.incrementAndGet() == 1 && retry;
                        return GetObjectResponse.builder()
                                .contentLength((long) (end - start))
                                .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(
                                        TEST_DATA, start, shortResponse ? start + 1 : end)))
                                .build();
                    }).when(objectStorage).getObject(any(GetObjectRequest.class));

                    List<FileRange> ranges = merged
                            ? Arrays.asList(FileRange.createFileRange(11, 2), FileRange.createFileRange(16, 2))
                            : Collections.singletonList(FileRange.createFileRange(11, 2));
                    stream.readVectored(ranges, length -> windowedBuffer(length, direct));
                    for (FileRange range : ranges) {
                        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                        assertEquals(direct, result.isDirect());
                        assertEquals(3, result.position());
                        assertEquals(range.getLength(), result.remaining());
                        for (int i = 0; i < range.getLength(); i++) {
                            assertEquals(TEST_DATA[(int) range.getOffset() + i], result.get());
                        }
                        // Prefix and suffix belong to the allocator, not to the requested range.
                        ByteBuffer all = result.duplicate();
                        all.clear();
                        assertEquals(99, all.get(0));
                        assertEquals(99, all.get(2));
                        assertEquals(99, all.get(3 + range.getLength()));
                    }
                    assertEquals(retry ? 2 : 1, attempts.get());
                }
            }
        }
    }

    @Test
    public void testZeroLengthReadPreservesAllocatorPosition() throws Exception {
        for (boolean direct : new boolean[] {false, true}) {
            FileRange range = FileRange.createFileRange(1234, 0);
            stream.readVectored(Collections.singletonList(range), length -> windowedBuffer(length, direct));
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertEquals(3, result.position());
            assertEquals(0, result.remaining());
            assertEquals(99, result.get(0));
        }
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
    }

    private static ByteBuffer windowedBuffer(int length, boolean direct) {
        ByteBuffer buffer = direct ? ByteBuffer.allocateDirect(length + 5) : ByteBuffer.allocate(length + 5);
        while (buffer.hasRemaining()) {
            buffer.put((byte) 99);
        }
        buffer.limit(3 + length);
        buffer.position(3);
        return buffer;
    }

    @Test
    public void testReadVectored_zeroLengthRangeCompletesWithoutGet() throws Exception {
        FileRange range = FileRange.createFileRange(1234, 0);

        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertEquals(0, result.remaining());
        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(1, stream.getVectoredRangesRequested());
        assertEquals(0, stream.getVectoredReadExceptions());
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void testReadVectored_rejectsConfiguredLogicalRangeLimitBeforeAllocation()
            throws Exception {
        BmcVectoredFSInputStream limitedStream = createStream(executor,
                VectoredReadContext.builder().maxRangesPerRequest(1).build());
        AtomicInteger allocations = new AtomicInteger();
        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(200000, 1000);

        try {
            limitedStream.readVectored(Arrays.asList(first, second), length -> {
                allocations.incrementAndGet();
                return ByteBuffer.allocate(length);
            });
            fail("Expected configured logical range limit to be enforced");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("configured maximum of 1"));
        }

        assertEquals(0, allocations.get());
        assertEquals(0, limitedStream.getVectoredReadOperations());
        assertFutureFailsWith(first, "configured maximum of 1");
        assertFutureFailsWith(second, "configured maximum of 1");
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
        limitedStream.close();
    }

    @Test
    public void testReadVectored_rejectsAggregateByteLimitBeforeAllocation() throws Exception {
        BmcVectoredFSInputStream limitedStream = createStream(executor,
                VectoredReadContext.builder().maxTotalRequestedBytes(1999).build());
        AtomicInteger allocations = new AtomicInteger();
        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(200000, 1000);

        try {
            limitedStream.readVectored(Arrays.asList(first, second), length -> {
                allocations.incrementAndGet();
                return ByteBuffer.allocate(length);
            });
            fail("Expected aggregate requested-byte limit to be enforced");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("Aggregate requested bytes 2000"));
            assertTrue(e.getMessage().contains("configured maximum of 1999"));
        }

        assertEquals(0, allocations.get());
        assertEquals(0, limitedStream.getVectoredReadOperations());
        assertFutureFailsWith(first, "configured maximum of 1999");
        assertFutureFailsWith(second, "configured maximum of 1999");
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
        limitedStream.close();
    }

    @Test
    public void testReadVectored_rejectsPhysicalReadLimitBeforeAllocation() throws Exception {
        BmcVectoredFSInputStream limitedStream = createStream(executor,
                VectoredReadContext.builder()
                        .minSeekForVectorReads(0)
                        .maxPhysicalReads(1)
                        .build());
        AtomicInteger allocations = new AtomicInteger();
        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(200000, 1000);

        try {
            limitedStream.readVectored(Arrays.asList(first, second), length -> {
                allocations.incrementAndGet();
                return ByteBuffer.allocate(length);
            });
            fail("Expected physical read limit to be enforced");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("Planned physical reads 2"));
            assertTrue(e.getMessage().contains("configured maximum of 1"));
        }

        assertEquals(0, allocations.get());
        assertEquals(0, limitedStream.getVectoredReadOperations());
        assertFutureFailsWith(first, "configured maximum of 1");
        assertFutureFailsWith(second, "configured maximum of 1");
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
        limitedStream.close();
    }

    @Test
    public void testReadVectored_physicalReadLimitUsesPostMergePlan() throws Exception {
        BmcVectoredFSInputStream limitedStream = createStream(executor,
                VectoredReadContext.builder()
                        .minSeekForVectorReads(128 * 1024)
                        .maxPhysicalReads(1)
                        .build());
        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(1500, 1000);

        limitedStream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

        assertEquals(1000, first.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(1000, second.getData().get(5, TimeUnit.SECONDS).remaining());
        verify(objectStorage, times(1)).getObject(any(GetObjectRequest.class));
        limitedStream.close();
    }

    @Test(expected = NullPointerException.class)
    public void testReadVectored_nullRanges() throws Exception {
        stream.readVectored(null, ByteBuffer::allocate);
    }

    @Test
    public void testReadVectored_etagMismatchFailsBatch() throws Exception {
        ExecutorService singleExecutor = Executors.newSingleThreadExecutor();
        BmcVectoredFSInputStream etagStream = null;
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            return GetObjectResponse.builder()
                    .eTag(start == 0 ? "etag-v1" : "etag-v2")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            etagStream = createStream(singleExecutor, VectoredReadContext.builder()
                    .activeRangeReads(1)
                    .changeDetectionEnabled(true)
                    .build());
            FileRange first = FileRange.createFileRange(0, 1000);
            FileRange second = FileRange.createFileRange(200000, 1000);

            etagStream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

            assertEquals(1000, first.getData().get(5, TimeUnit.SECONDS).remaining());
            assertFutureFailsWith(second, "ETag changed");
            assertEquals(1, etagStream.getChangeDetectionViolations());
            assertEquals(1, etagStream.getVectoredReadExceptions());
        } finally {
            if (etagStream != null) {
                etagStream.close();
            }
            singleExecutor.shutdownNow();
        }
    }

    @Test
    public void testReadFailureCounterIsVisibleInsideCompletionCallback() throws Exception {
        for (boolean async : new boolean[] {false, true}) {
            useSingleReadWorker(0);
            ControlledTransport transport = new ControlledTransport();
            CountDownLatch requestStarted = new CountDownLatch(1);
            CountDownLatch respond = gateSdkReads(requestStarted, true);
            if (async) {
                enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            }
            FileRange range = FileRange.createFileRange(0, 2);
            try {
                stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
                ControlledGet get = async ? transport.take() : null;
                if (!async) assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
                CompletableFuture<Long> observed = range.getData().handle((buffer, failure) -> {
                    assertNotNull(failure);
                    return stream.getVectoredReadExceptions();
                });
                if (async) {
                    get.completion.completeExceptionally(
                            new OciNettyRangeGetTransport.RangeGetStatusException(403, 0));
                } else {
                    respond.countDown();
                }
                assertEquals(Long.valueOf(1), observed.get(5, TimeUnit.SECONDS));
                assertEquals(1, stream.getVectoredReadExceptions());
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    public void testZeroLengthFailureCounterIsVisibleInsideCompletionCallback() throws Exception {
        FileRange range = FileRange.createFileRange(0, 0);
        AtomicReference<CompletableFuture<Long>> observed = new AtomicReference<>();
        stream.readVectored(Collections.singletonList(range), size -> {
            observed.set(range.getData().handle((buffer, failure) -> {
                assertNotNull(failure);
                return stream.getVectoredReadExceptions();
            }));
            throw new IllegalStateException("Allocation failed");
        });
        assertEquals(Long.valueOf(1), observed.get().get(5, TimeUnit.SECONDS));
    }

    @Test
    public void testValidationFailureCounterIsVisibleInsideCompletionCallback() throws Exception {
        FileRange range = mock(FileRange.class);
        when(range.getOffset()).thenReturn(FILE_LENGTH);
        when(range.getLength()).thenReturn(1);
        AtomicReference<CompletableFuture<Long>> observed = new AtomicReference<>();
        doAnswer(call -> {
            CompletableFuture<ByteBuffer> future = (CompletableFuture<ByteBuffer>) call.getArguments()[0];
            observed.set(future.handle((buffer, failure) -> {
                assertNotNull(failure);
                return stream.getVectoredReadExceptions();
            }));
            return null;
        }).when(range).setData(any());
        try {
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            fail("Expected validation failure");
        } catch (EOFException expected) {
            assertEquals(Long.valueOf(1), observed.get().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testLosingReadFailureDoesNotCountExternalFutureCompletion() throws Exception {
        for (int completion = 0; completion < 5; completion++) {
            useSingleReadWorker(0);
            ControlledTransport transport = new ControlledTransport();
            enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            CompletableFuture<Long> batchCounter = observeExceptionCountAfterBatch();
            FileRange range = FileRange.createFileRange(0, 2);
            AtomicInteger releases = new AtomicInteger();
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                    ignored -> releases.incrementAndGet());
            ControlledGet get = transport.take();
            CompletableFuture<ByteBuffer> future = range.getData();
            ByteBuffer externalBuffer = ByteBuffer.allocate(2);
            IOException externalFailure = new IOException("Caller completed the future");
            switch (completion) {
            case 0:
                assertTrue(future.cancel(false));
                assertTrue(future.cancel(false));
                break;
            case 1:
                assertTrue(future.complete(externalBuffer));
                break;
            case 2:
                assertTrue(future.completeExceptionally(externalFailure));
                break;
            case 3:
                future.obtrudeValue(externalBuffer);
                break;
            default:
                future.obtrudeException(externalFailure);
            }
            get.completion.completeExceptionally(
                    new OciNettyRangeGetTransport.RangeGetStatusException(403, 0));
            assertEquals(Long.valueOf(0), batchCounter.get(5, TimeUnit.SECONDS));
            assertEquals(1, releases.get());
            assertFalse(future.complete(ByteBuffer.allocate(2)));
            assertFalse(future.completeExceptionally(new IOException("Duplicate failure")));
            assertEquals(0, stream.getVectoredReadExceptions());
        }
    }

    @Test
    public void testNullFutureFailureDoesNotClaimCompletionAndForcedOverwriteRemainsSupported()
            throws Exception {
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        CompletableFuture<Long> batchCounter = observeExceptionCountAfterBatch();
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        ControlledGet get = transport.take();
        CompletableFuture<ByteBuffer> future = range.getData();
        try {
            future.completeExceptionally(null);
            fail("Expected null failure rejection");
        } catch (NullPointerException expected) {
            assertFalse(future.isDone());
        }
        try {
            future.obtrudeException(null);
            fail("Expected null forced failure rejection");
        } catch (NullPointerException expected) {
            assertFalse(future.isDone());
        }
        ByteBuffer replacement = ByteBuffer.allocate(2);
        CompletableFuture<Long> observed = future.handle((buffer, failure) -> {
            assertNotNull(failure);
            try {
                // Completion must not hold a monitor needed by another completion contender.
                assertFalse(executor.submit(() -> future.complete(replacement))
                        .get(5, TimeUnit.SECONDS));
            } catch (Exception error) {
                throw new RuntimeException(error);
            }
            future.obtrudeValue(replacement);
            return stream.getVectoredReadExceptions();
        });
        get.completion.completeExceptionally(
                new OciNettyRangeGetTransport.RangeGetStatusException(403, 0));
        assertEquals(Long.valueOf(1), observed.get(5, TimeUnit.SECONDS));
        assertEquals(Long.valueOf(1), batchCounter.get(5, TimeUnit.SECONDS));
        org.junit.Assert.assertSame(replacement, future.get(5, TimeUnit.SECONDS));
        assertFalse(future.cancel(false));
        IOException forced = new IOException("Forced replacement failure");
        future.obtrudeException(forced);
        try {
            future.get(5, TimeUnit.SECONDS);
            fail("Expected forced replacement failure");
        } catch (ExecutionException expected) {
            org.junit.Assert.assertSame(forced, expected.getCause());
        }
        assertEquals(1, stream.getVectoredReadExceptions());
    }

    private CompletableFuture<Long> observeExceptionCountAfterBatch() {
        CompletableFuture<Long> counter = new CompletableFuture<>();
        stream.setRangeGetMetricsListener(new com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener() {
            public void recordRangeGet(long elapsed, long bytes, Exception failure,
                    int retries, int retry503, int retry429) {}
            public void recordVectoredBatchReadyTime(long elapsed, Exception failure) {
                counter.complete(stream.getVectoredReadExceptions());
            }
        });
        return counter;
    }

    @Test
    public void testReadVectoredPinsEveryGetToOpenETag() throws Exception {
        ConcurrentLinkedQueue<String> ifMatchValues = new ConcurrentLinkedQueue<>();
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            ifMatchValues.add(request.getIfMatch());
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            return GetObjectResponse.builder()
                    .eTag("open-etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileStatus versionedStatus = new BmcFileStatus(
                FILE_LENGTH,
                false,
                1,
                128 * 1024 * 1024,
                System.currentTimeMillis(),
                new Path("/test/file.parquet"),
                "open-etag");
        BmcVectoredFSInputStream pinnedStream = new BmcVectoredFSInputStream(
                objectStorage,
                versionedStatus,
                requestBuilder,
                3,
                statistics,
                executor,
                VectoredReadContext.getDefault(),
                retryMetricsCollector);

        try {
            List<FileRange> ranges = Arrays.asList(
                    FileRange.createFileRange(0, 1000),
                    FileRange.createFileRange(200000, 1000),
                    FileRange.createFileRange(500000, 1000));
            pinnedStream.readVectored(ranges, ByteBuffer::allocate);
            for (FileRange range : ranges) {
                assertEquals(1000, range.getData().get(5, TimeUnit.SECONDS).remaining());
            }

            assertEquals(3, ifMatchValues.size());
            for (String ifMatch : ifMatchValues) {
                assertEquals("open-etag", ifMatch);
            }
            assertEquals("open-etag", pinnedStream.getExpectedETag());
        } finally {
            pinnedStream.close();
        }
    }

    @Test
    public void testReadVectoredMapsIfMatchFailureToRemoteFileChanged() throws Exception {
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            assertEquals("open-etag", request.getIfMatch());
            throw new BmcException(412, "PreconditionFailed", "ETag changed", "request-id");
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileStatus versionedStatus = new BmcFileStatus(
                FILE_LENGTH,
                false,
                1,
                128 * 1024 * 1024,
                System.currentTimeMillis(),
                new Path("/test/file.parquet"),
                "open-etag");
        for (boolean merged : new boolean[] {false, true}) {
            CountDownLatch batchRecorded = new CountDownLatch(1);
            AtomicInteger batchCallbacks = new AtomicInteger();
            AtomicReference<Long> batchEtagViolations = new AtomicReference<>();
            BmcVectoredFSInputStream pinnedStream = new BmcVectoredFSInputStream(
                    objectStorage,
                    versionedStatus,
                    requestBuilder,
                    3,
                    statistics,
                    executor,
                    VectoredReadContext.getDefault(),
                    retryMetricsCollector);
            pinnedStream.setRangeGetMetricsListener(
                    new com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener() {
                        public void recordRangeGet(long elapsed, long bytes, Exception failure,
                                int retries, int retry503, int retry429) {}

                        public void recordVectoredBatchStats(long logicalRanges, long physicalReads,
                                long mergedRanges, long logicalBytes, long physicalBytes, long gapBytes,
                                long wireAttempts, long rejectedExecutions, long cancelledReads,
                                long etagViolations, int activeRequests, int pendingRequests,
                                int pendingHighWaterMark, long activeBytes) {
                            batchEtagViolations.set(etagViolations);
                            batchCallbacks.incrementAndGet();
                            batchRecorded.countDown();
                        }
                    });

            try {
                List<FileRange> ranges = merged
                        ? Arrays.asList(FileRange.createFileRange(0, 1000),
                                FileRange.createFileRange(2000, 1000))
                        : Collections.singletonList(FileRange.createFileRange(0, 1000));
                pinnedStream.readVectored(ranges, ByteBuffer::allocate);

                for (FileRange range : ranges) {
                    assertFutureFailsWith(range, "Remote object changed during vectored read");
                    assertFutureHasCause(range, BmcRemoteFileChangedException.class);
                }
                assertTrue("Missing SDK precondition-failure batch metrics",
                        batchRecorded.await(5, TimeUnit.SECONDS));
                assertEquals(Long.valueOf(1), batchEtagViolations.get());
                assertEquals(1, pinnedStream.getChangeDetectionViolations());
                assertEquals(ranges.size(), pinnedStream.getVectoredReadExceptions());
            } finally {
                pinnedStream.close();
            }
            assertEquals("A failed batch must be recorded exactly once", 1, batchCallbacks.get());
        }
        verify(objectStorage, times(2)).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void testReadVectored_concurrentBatchesHaveIndependentETags() throws Exception {
        CountDownLatch firstRequestStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstRequest = new CountDownLatch(1);
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            if (start == 0) {
                firstRequestStarted.countDown();
                releaseFirstRequest.await(5, TimeUnit.SECONDS);
            }
            return GetObjectResponse.builder()
                    .eTag(start == 0 ? "batch-one-etag" : "batch-two-etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileRange firstBatchRange = FileRange.createFileRange(0, 1000);
        FileRange secondBatchRange = FileRange.createFileRange(200000, 1000);
        stream.readVectored(Collections.singletonList(firstBatchRange), ByteBuffer::allocate);
        assertTrue(firstRequestStarted.await(5, TimeUnit.SECONDS));

        stream.readVectored(Collections.singletonList(secondBatchRange), ByteBuffer::allocate);
        assertEquals(1000, secondBatchRange.getData().get(5, TimeUnit.SECONDS).remaining());
        releaseFirstRequest.countDown();
        assertEquals(1000, firstBatchRange.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(0, stream.getChangeDetectionViolations());
    }

    @Test
    public void testReadVectored_shortDisjointReadFailsFuture() throws Exception {
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue();
            byte[] shortData = Arrays.copyOfRange(TEST_DATA, start, end);
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) shortData.length)
                    .inputStream(new ByteArrayInputStream(shortData))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        assertFutureFailsWith(range, "Short read");
    }

    @Test
    public void testReadVectored_shortMergedReadFailsEveryFuture() throws Exception {
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int endExclusive = request.getRange().getEndByte().intValue();
            byte[] shortData = Arrays.copyOfRange(TEST_DATA, start, endExclusive);
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) shortData.length)
                    .inputStream(new ByteArrayInputStream(shortData))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(1500, 1000);
        stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);

        assertFutureFailsWith(first, "Unexpected EOF");
        assertFutureFailsWith(second, "Unexpected EOF");
    }

    @Test
    public void testReadVectored_streamsMaximumMergedResponseWithBoundedScratchBuffer() throws Exception {
        // Exercise the documented 100 MiB upper bound. Only the two 4 KiB
        // destination buffers and the fixed-size scratch buffer may be
        // allocated; the 100 MiB response must never be materialized.
        final int objectLength = 100 * 1024 * 1024;
        final int secondOffset = objectLength - 4096;
        AtomicInteger getCalls = new AtomicInteger();
        AtomicInteger maxReadRequest = new AtomicInteger();
        AtomicInteger allocatedBytes = new AtomicInteger();

        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            getCalls.incrementAndGet();
            return GetObjectResponse.builder()
                    .contentLength((long) (end - start))
                    .inputStream(new PatternInputStream(
                            start, end - start, maxReadRequest))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileStatus largeStatus = new FileStatus(
                objectLength,
                false,
                1,
                128 * 1024 * 1024,
                System.currentTimeMillis(),
                new Path("/test/large-file.parquet"));
        BmcVectoredFSInputStream largeStream = new BmcVectoredFSInputStream(
                objectStorage,
                largeStatus,
                requestBuilder,
                3,
                statistics,
                executor,
                VectoredReadContext.builder()
                        .minSeekForVectorReads(objectLength)
                        .maxReadSizeForVectorReads(objectLength)
                        .activeRangeReads(1)
                        .build(),
                retryMetricsCollector);

        try {
            FileRange first = FileRange.createFileRange(0, 4096);
            FileRange second = FileRange.createFileRange(secondOffset, 4096);
            largeStream.readVectored(
                    Arrays.asList(first, second),
                    length -> {
                        allocatedBytes.addAndGet(length);
                        return ByteBuffer.allocate(length);
                    });

            assertPattern(first.getData().get(30, TimeUnit.SECONDS), 0);
            assertPattern(second.getData().get(30, TimeUnit.SECONDS), secondOffset);
            assertEquals(1, getCalls.get());
            assertEquals(8192, allocatedBytes.get());
            assertTrue("Merged response read request exceeded bounded scratch size: " +
                            maxReadRequest.get(),
                    maxReadRequest.get() <= BmcVectoredFSInputStream.MERGED_READ_SCRATCH_BUFFER_SIZE);
            assertEquals((long) secondOffset + 4096, statistics.getBytesRead());
        } finally {
            largeStream.close();
        }
    }

    @Test
    public void testReadVectored_allocatorFailureCompletesFuture() throws Exception {
        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range), ignored -> {
            throw new IllegalStateException("allocator failed");
        });

        assertFutureFailsWith(range, "IllegalStateException");
    }

    @Test
    public void testReadVectored_nullAllocatorResultCompletesFuture() throws Exception {
        AtomicInteger releases = new AtomicInteger();
        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(
                Collections.singletonList(range),
                ignored -> null,
                ignored -> releases.incrementAndGet());

        assertFutureFailsWith(range, "Buffer allocator returned null");
        assertEquals(0, releases.get());
    }

    @Test
    public void testReadVectored_undersizedBufferIsReleasedOnce() throws Exception {
        AtomicInteger releases = new AtomicInteger();
        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(
                Collections.singletonList(range),
                ignored -> ByteBuffer.allocate(999),
                ignored -> releases.incrementAndGet());

        assertFutureFailsWith(range, "Allocated buffer too small");
        assertEquals(1, releases.get());
    }

    @Test
    public void testReadVectored_mergedAllocatorFailureCompletesEveryFuture() throws Exception {
        FileRange first = FileRange.createFileRange(0, 1000);
        FileRange second = FileRange.createFileRange(1500, 1000);
        stream.readVectored(Arrays.asList(first, second), ignored -> null);

        assertFutureFailsWith(first, "Buffer allocator returned null");
        assertFutureFailsWith(second, "earlier allocation error");
        assertEquals(2, stream.getVectoredReadExceptions());
    }

    @Test
    public void testReadVectored_executorRejectionCompletesFuture() throws Exception {
        ExecutorService rejectedExecutor = Executors.newSingleThreadExecutor();
        rejectedExecutor.shutdownNow();
        BmcVectoredFSInputStream rejectedStream = createStream(
                rejectedExecutor, VectoredReadContext.getDefault());
        try {
            FileRange range = FileRange.createFileRange(0, 1000);
            rejectedStream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            assertFutureFailsWith(range, "RejectedExecutionException");
        } finally {
            rejectedStream.close();
        }
    }

    @Test
    public void testBoundedDispatcherDoesNotBlockSharedExecutorThreads() throws Exception {
        CountDownLatch firstRequestStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstRequest = new CountDownLatch(1);
        ExecutorService sharedExecutor = Executors.newFixedThreadPool(2);
        BmcVectoredFSInputStream boundedStream = null;

        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            if (start == 0) {
                firstRequestStarted.countDown();
                releaseFirstRequest.await(5, TimeUnit.SECONDS);
            }
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            boundedStream = createStream(sharedExecutor, VectoredReadContext.builder()
                    .activeRangeReads(1)
                    .build());
            List<FileRange> ranges = Arrays.asList(
                    FileRange.createFileRange(0, 1000),
                    FileRange.createFileRange(200000, 1000),
                    FileRange.createFileRange(400000, 1000));
            boundedStream.readVectored(ranges, ByteBuffer::allocate);
            assertTrue(firstRequestStarted.await(5, TimeUnit.SECONDS));

            CountDownLatch unrelatedWorkRan = new CountDownLatch(1);
            sharedExecutor.execute(unrelatedWorkRan::countDown);
            assertTrue(
                    "Queued vectored reads occupied a shared executor thread",
                    unrelatedWorkRan.await(5, TimeUnit.SECONDS));

            releaseFirstRequest.countDown();
            for (FileRange range : ranges) {
                assertEquals(1000, range.getData().get(5, TimeUnit.SECONDS).remaining());
            }
        } finally {
            releaseFirstRequest.countDown();
            if (boundedStream != null) {
                boundedStream.close();
            }
            sharedExecutor.shutdownNow();
        }
    }

    @Test
    public void testBoundedDispatchIsFairAcrossStreamsSharingAnExecutor() throws Exception {
        CountDownLatch firstRequestStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstRequest = new CountDownLatch(1);
        ExecutorService sharedExecutor = Executors.newSingleThreadExecutor();
        ConcurrentLinkedQueue<String> requestOrder = new ConcurrentLinkedQueue<>();
        BmcVectoredFSInputStream firstStream = null;
        BmcVectoredFSInputStream secondStream = null;

        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            requestOrder.add(request.getObjectName());
            if ("test/file.parquet".equals(request.getObjectName())
                    && firstRequestStarted.getCount() != 0) {
                firstRequestStarted.countDown();
                releaseFirstRequest.await(5, TimeUnit.SECONDS);
            }
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(
                            Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            VectoredReadContext oneAtATime = VectoredReadContext.builder()
                    .minSeekForVectorReads(1)
                    .activeRangeReads(1)
                    .build();
            firstStream = createStream(sharedExecutor, oneAtATime);
            secondStream = new BmcVectoredFSInputStream(
                    objectStorage,
                    fileStatus,
                    () -> GetObjectRequest.builder()
                            .namespaceName("namespace")
                            .bucketName("bucket")
                            .objectName("test/fairness-b.parquet"),
                    3,
                    statistics,
                    sharedExecutor,
                    oneAtATime,
                    retryMetricsCollector);

            List<FileRange> firstRanges = Arrays.asList(
                    FileRange.createFileRange(0, 1000),
                    FileRange.createFileRange(200000, 1000),
                    FileRange.createFileRange(400000, 1000));
            firstStream.readVectored(firstRanges, ByteBuffer::allocate);
            assertTrue(firstRequestStarted.await(5, TimeUnit.SECONDS));

            FileRange secondRange = FileRange.createFileRange(600000, 1000);
            secondStream.readVectored(
                    Collections.singletonList(secondRange), ByteBuffer::allocate);
            releaseFirstRequest.countDown();

            assertEquals(1000,
                    secondRange.getData().get(5, TimeUnit.SECONDS).remaining());
            for (FileRange range : firstRanges) {
                assertEquals(1000, range.getData().get(5, TimeUnit.SECONDS).remaining());
            }

            assertEquals(
                    "A stream with queued work must not monopolize the shared executor",
                    Arrays.asList(
                            "test/file.parquet",
                            "test/fairness-b.parquet",
                            "test/file.parquet",
                            "test/file.parquet"),
                    Arrays.asList(requestOrder.toArray(new String[0])));
        } finally {
            releaseFirstRequest.countDown();
            if (firstStream != null) {
                firstStream.close();
            }
            if (secondStream != null) {
                secondStream.close();
            }
            sharedExecutor.shutdownNow();
        }
    }

    @Test
    public void testBoundedDispatcherLimitsConcurrentObjectRequests() throws Exception {
        CountDownLatch firstTwoRequestsStarted = new CountDownLatch(2);
        CountDownLatch thirdRequestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequests = new CountDownLatch(1);
        AtomicInteger activeRequests = new AtomicInteger();
        AtomicInteger peakActiveRequests = new AtomicInteger();
        ExecutorService sharedExecutor = Executors.newFixedThreadPool(4);
        BmcVectoredFSInputStream boundedStream = null;

        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int active = activeRequests.incrementAndGet();
            peakActiveRequests.updateAndGet(previous -> Math.max(previous, active));
            if (active > 2) {
                thirdRequestStarted.countDown();
            }
            firstTwoRequestsStarted.countDown();
            try {
                releaseRequests.await(5, TimeUnit.SECONDS);
                int start = request.getRange().getStartByte().intValue();
                int end = request.getRange().getEndByte().intValue() + 1;
                return GetObjectResponse.builder()
                        .eTag("etag")
                        .contentLength((long) (end - start))
                        .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                        .build();
            } finally {
                activeRequests.decrementAndGet();
            }
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            boundedStream = createStream(sharedExecutor, VectoredReadContext.builder()
                    .activeRangeReads(2)
                    .build());
            List<FileRange> ranges = Arrays.asList(
                    FileRange.createFileRange(0, 1000),
                    FileRange.createFileRange(200000, 1000),
                    FileRange.createFileRange(400000, 1000),
                    FileRange.createFileRange(600000, 1000));
            boundedStream.readVectored(ranges, ByteBuffer::allocate);

            assertTrue(firstTwoRequestsStarted.await(5, TimeUnit.SECONDS));
            assertFalse(
                    "More Object Storage requests started than activeRangeReads allows",
                    thirdRequestStarted.await(250, TimeUnit.MILLISECONDS));

            releaseRequests.countDown();
            for (FileRange range : ranges) {
                assertEquals(1000, range.getData().get(5, TimeUnit.SECONDS).remaining());
            }
            assertEquals(2, peakActiveRequests.get());
        } finally {
            releaseRequests.countDown();
            if (boundedStream != null) {
                boundedStream.close();
            }
            sharedExecutor.shutdownNow();
        }
    }

    @Test
    public void testReadVectored_unsortedRanges() throws Exception {
        // Provide ranges out of order - should be sorted internally
        FileRange range1 = FileRange.createFileRange(500000, 1000);
        FileRange range2 = FileRange.createFileRange(0, 1000);
        FileRange range3 = FileRange.createFileRange(200000, 1000);

        List<FileRange> ranges = Arrays.asList(range1, range2, range3);

        stream.readVectored(ranges, ByteBuffer::allocate);

        // All should complete successfully
        for (FileRange range : ranges) {
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertNotNull(result);
            assertEquals(1000, result.remaining());
        }
    }

    @Test
    public void testReadVectored_rangeAtEndOfFile() throws Exception {
        // Range at the very end of the file
        int length = 1000;
        long offset = FILE_LENGTH - length;
        FileRange range = FileRange.createFileRange(offset, length);

        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertNotNull(result);
        assertEquals(length, result.remaining());

        byte[] expected = Arrays.copyOfRange(TEST_DATA, (int) offset, (int) FILE_LENGTH);
        byte[] actual = new byte[length];
        result.get(actual);
        assertArrayEquals(expected, actual);
    }

    @Test
    public void testReadVectored_reusedCompletedRangeGetsFreshFuture() throws Exception {
        FileRange range = FileRange.createFileRange(0, 1000);

        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        CompletableFuture<ByteBuffer> firstFuture = range.getData();
        ByteBuffer firstResult = firstFuture.get(5, TimeUnit.SECONDS);
        assertNotNull(firstResult);

        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        CompletableFuture<ByteBuffer> secondFuture = range.getData();

        assertNotSame(firstFuture, secondFuture);

        ByteBuffer secondResult = secondFuture.get(5, TimeUnit.SECONDS);
        assertNotNull(secondResult);
        assertEquals(1000, secondResult.remaining());
    }

    @Test
    public void testReadVectored_rangeExceedsFile() throws Exception {
        // Range that extends beyond file - should fail
        FileRange range = FileRange.createFileRange(FILE_LENGTH - 500, 1000);

        try {
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            // Should get IOException
            range.getData().get(5, TimeUnit.SECONDS);
            fail("Expected exception for range exceeding file");
        } catch (IOException | ExecutionException e) {
            // Expected
        }
    }

    @Test
    public void testReadVectored_negativeOffset() throws Exception {
        FileRange range = FileRange.createFileRange(-1, 100);

        try {
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            fail("Expected exception for negative offset");
        } catch (IOException e) {
            // Expected
        }
    }

    @Test
    public void testReadVectored_overlappingRanges() throws Exception {
        FileRange range1 = FileRange.createFileRange(0, 1000);
        FileRange range2 = FileRange.createFileRange(500, 1000);  // Overlaps with range1

        try {
            stream.readVectored(Arrays.asList(range1, range2), ByteBuffer::allocate);
            fail("Expected exception for overlapping ranges");
        } catch (IllegalArgumentException e) {
            // Expected
        }
    }

    @Test
    public void testReadVectored_rejectsInFlightRangeReuse() throws Exception {
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        ExecutorService blockingExecutor = Executors.newSingleThreadExecutor();
        BmcVectoredFSInputStream blockingStream = null;

        doAnswer(new Answer<GetObjectResponse>() {
                    @Override
                    public GetObjectResponse answer(InvocationOnMock invocation) throws Throwable {
                        GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                        Range range = request.getRange();
                        long startByte = range != null ? range.getStartByte().longValue() : 0L;
                        Long endByte = range != null ? range.getEndByte() : null;

                        if (range != null && startByte == 0L) {
                            requestStarted.countDown();
                            releaseRequest.await(5, TimeUnit.SECONDS);
                        }

                        int start = (int) startByte;
                        int end = endByte != null ? endByte.intValue() + 1 : (int) FILE_LENGTH;
                        byte[] rangeData = Arrays.copyOfRange(TEST_DATA, start, end);

                        return GetObjectResponse.builder()
                                .contentLength((long) (end - start))
                                .inputStream(new ByteArrayInputStream(rangeData))
                                .build();
                    }
                }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            VectoredReadContext context = VectoredReadContext.builder()
                    .minSeekForVectorReads(128 * 1024)
                    .maxReadSizeForVectorReads(2 * 1024 * 1024)
                    .activeRangeReads(1)
                    .build();
            blockingStream = new BmcVectoredFSInputStream(
                    objectStorage,
                    fileStatus,
                    requestBuilder,
                    3,
                    statistics,
                    blockingExecutor,
                    context,
                    retryMetricsCollector);

            FileRange range = FileRange.createFileRange(0, 1000);
            blockingStream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));

            try {
                blockingStream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
                fail("Expected exception for reusing a FileRange with an in-flight future");
            } catch (IOException e) {
                assertTrue(e.getMessage().contains("already associated with an in-flight vectored read"));
            }
        } finally {
            releaseRequest.countDown();
            if (blockingStream != null) {
                blockingStream.close();
            }
            blockingExecutor.shutdown();
            blockingExecutor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testUnbuffer() throws Exception {
        // Start a read operation
        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        // Call unbuffer
        stream.unbuffer();

        // Future operations should be stopped
        // Note: Already in-flight operations may still complete
    }

    @Test
    public void testReadVectoredAfterUnbuffer() throws Exception {
        // First batch
        FileRange range1 = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range1), ByteBuffer::allocate);
        range1.getData().get(5, TimeUnit.SECONDS);

        // Cancel via unbuffer — stream remains logically open
        stream.unbuffer();

        // A subsequent readVectored must succeed. Without resetting the stop
        // flag at the start of readVectored, every task would short-circuit
        // with InterruptedIOException.
        FileRange range2 = FileRange.createFileRange(2000, 1000);
        stream.readVectored(Collections.singletonList(range2), ByteBuffer::allocate);
        ByteBuffer buf = range2.getData().get(5, TimeUnit.SECONDS);
        assertNotNull(buf);
        assertEquals(2, stream.getVectoredReadOperations());
    }

    @Test
    public void testUnbufferCancelsQueuedTasks() throws Exception {
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        ExecutorService blockingExecutor = Executors.newSingleThreadExecutor();
        BmcVectoredFSInputStream blockingStream = null;

        doAnswer(new Answer<GetObjectResponse>() {
                    @Override
                    public GetObjectResponse answer(InvocationOnMock invocation) throws Throwable {
                        GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                        Range range = request.getRange();
                        long startByte = range != null ? range.getStartByte().longValue() : 0L;
                        Long endByte = range != null ? range.getEndByte() : null;

                        if (range != null && startByte == 0L) {
                            requestStarted.countDown();
                            releaseRequest.await(5, TimeUnit.SECONDS);
                        }

                        int start = (int) startByte;
                        int end = endByte != null ? endByte.intValue() + 1 : (int) FILE_LENGTH;
                        byte[] rangeData = Arrays.copyOfRange(TEST_DATA, start, end);

                        return GetObjectResponse.builder()
                                .contentLength((long) (end - start))
                                .inputStream(new ByteArrayInputStream(rangeData))
                                .build();
                    }
                }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            VectoredReadContext context = VectoredReadContext.builder()
                    .minSeekForVectorReads(128 * 1024)
                    .maxReadSizeForVectorReads(2 * 1024 * 1024)
                    .activeRangeReads(1)
                    .build();
            blockingStream = new BmcVectoredFSInputStream(
                    objectStorage,
                    fileStatus,
                    requestBuilder,
                    3,
                    statistics,
                    blockingExecutor,
                    context,
                    retryMetricsCollector);

            FileRange range1 = FileRange.createFileRange(0, 1000);
            FileRange range2 = FileRange.createFileRange(200000, 1000);
            blockingStream.readVectored(Arrays.asList(range1, range2), ByteBuffer::allocate);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));

            blockingStream.unbuffer();

            try {
                range2.getData().get(5, TimeUnit.SECONDS);
                fail("Expected queued range to fail after unbuffer");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof InterruptedIOException);
                assertEquals("Vectored IO operations have been stopped",
                        e.getCause().getCause().getMessage());
            }
        } finally {
            releaseRequest.countDown();
            if (blockingStream != null) {
                blockingStream.close();
            }
            blockingExecutor.shutdown();
            blockingExecutor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testUnbufferReleasesBufferFromInFlightRequest() throws Exception {
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        ExecutorService blockingExecutor = Executors.newSingleThreadExecutor();
        BmcVectoredFSInputStream blockingStream = null;

        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            requestStarted.countDown();
            releaseRequest.await(5, TimeUnit.SECONDS);
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            blockingStream = createStream(blockingExecutor, VectoredReadContext.builder()
                    .activeRangeReads(1)
                    .build());
            FileRange range = FileRange.createFileRange(0, 1000);
            blockingStream.readVectored(
                    Collections.singletonList(range),
                    ByteBuffer::allocate,
                    ignored -> releases.incrementAndGet());
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));

            blockingStream.unbuffer();
            releaseRequest.countDown();

            assertFutureFailsWith(range, "Vectored IO operations have been stopped");
            assertEquals(1, releases.get());
        } finally {
            releaseRequest.countDown();
            if (blockingStream != null) {
                blockingStream.close();
            }
            blockingExecutor.shutdownNow();
        }
    }

    @Test
    public void testClose() throws Exception {
        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        stream.close();

        // Stream should be closed
        try {
            stream.readVectored(Collections.singletonList(
                    FileRange.createFileRange(1000, 100)), ByteBuffer::allocate);
            fail("Expected IOException after close");
        } catch (IOException e) {
            // Expected - stream is closed
        }
    }

    @Test
    public void testCloseCancelsQueuedTasksWithInterruptedIOException() throws Exception {
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseRequest = new CountDownLatch(1);
        ExecutorService blockingExecutor = Executors.newSingleThreadExecutor();
        BmcVectoredFSInputStream blockingStream = null;
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            if (start == 0) {
                requestStarted.countDown();
                releaseRequest.await(5, TimeUnit.SECONDS);
            }
            return GetObjectResponse.builder()
                    .eTag("etag")
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        try {
            blockingStream = createStream(blockingExecutor, VectoredReadContext.builder()
                    .activeRangeReads(1)
                    .build());
            FileRange running = FileRange.createFileRange(0, 1000);
            FileRange queued = FileRange.createFileRange(200000, 1000);
            blockingStream.readVectored(Arrays.asList(running, queued), ByteBuffer::allocate);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));

            blockingStream.close();

            try {
                queued.getData().get(5, TimeUnit.SECONDS);
                fail("Expected queued range to fail on close");
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof InterruptedIOException);
            }
        } finally {
            releaseRequest.countDown();
            if (blockingStream != null) {
                blockingStream.close();
            }
            blockingExecutor.shutdownNow();
        }
    }

    @Test
    public void testStatisticsTracking() throws Exception {
        FileRange range1 = FileRange.createFileRange(0, 1000);
        FileRange range2 = FileRange.createFileRange(200000, 1000);

        stream.readVectored(Arrays.asList(range1, range2), ByteBuffer::allocate);

        range1.getData().get(5, TimeUnit.SECONDS);
        range2.getData().get(5, TimeUnit.SECONDS);

        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(2, stream.getVectoredRangesRequested());
    }

    @Test
    public void testHadoopIOStatisticsAreVisibleThroughFSDataInputStream() throws Exception {
        FSDataInputStream hadoopStream = new FSDataInputStream(stream);
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 1000),
                FileRange.createFileRange(1500, 1000),
                FileRange.createFileRange(3000, 1000));

        hadoopStream.readVectored(ranges, ByteBuffer::allocate);
        for (FileRange range : ranges) {
            range.getData().get(5, TimeUnit.SECONDS);
        }

        IOStatistics ioStatistics = hadoopStream.getIOStatistics();
        assertNotNull(ioStatistics);
        assertEquals(Long.valueOf(1), ioStatistics.counters().get(
                STREAM_READ_VECTORED_OPERATIONS));
        assertEquals(Long.valueOf(3), ioStatistics.counters().get(
                STREAM_READ_VECTORED_INCOMING_RANGES));
        assertEquals(Long.valueOf(1), ioStatistics.counters().get(
                STREAM_READ_VECTORED_COMBINED_RANGES));
        assertEquals(Long.valueOf(1000), ioStatistics.counters().get(
                STREAM_READ_VECTORED_READ_BYTES_DISCARDED));
        assertEquals(Long.valueOf(1), ioStatistics.counters().get(
                org.apache.hadoop.fs.statistics.StoreStatisticNames.ACTION_HTTP_GET_REQUEST));
        assertEquals(Long.valueOf(4000), ioStatistics.counters().get(
                org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_TOTAL_BYTES));
        assertEquals(Long.valueOf(0), ioStatistics.counters().get(
                STREAM_READ_EXCEPTIONS));
    }

    @Test
    public void testTransportCallbackCountsEveryHttpGetAttempt() throws Exception {
        AtomicInteger objectStorageCalls = new AtomicInteger();
        doAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            objectStorageCalls.incrementAndGet();
            // Simulate the OCI SDK executing the initial request and one retry.
            invokeHttpRequestCallback(request);
            invokeHttpRequestCallback(request);
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            return GetObjectResponse.builder()
                    .contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(
                            Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));

        FileRange range = FileRange.createFileRange(0, 1000);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertEquals(1000, range.getData().get(5, TimeUnit.SECONDS).remaining());

        assertEquals(1, objectStorageCalls.get());
        assertEquals(2, stream.getVectoredGetRequests());
        assertEquals(1000, stream.getVectoredBytesRead());
    }

    @Test
    public void testDirectBufferAllocation() throws Exception {
        FileRange range = FileRange.createFileRange(0, 1000);

        stream.readVectored(Collections.singletonList(range),
                length -> ByteBuffer.allocateDirect(length));

        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertNotNull(result);
        assertTrue(result.isDirect());
        assertEquals(1000, result.remaining());
    }

    @Test
    public void testToString() {
        String str = stream.toString();
        assertNotNull(str);
        assertTrue(str.contains("BmcVectoredFSInputStream"));
        assertTrue(str.contains("path="));
    }

    @Test
    public void testDefaultContext() throws Exception {
        // Create stream with null context - should use defaults
        BmcVectoredFSInputStream defaultStream = new BmcVectoredFSInputStream(
                objectStorage,
                fileStatus,
                requestBuilder,
                3,
                statistics,
                executor,
                null,  // null context
                retryMetricsCollector);

        FileRange range = FileRange.createFileRange(0, 1000);
        defaultStream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertNotNull(result);

        defaultStream.close();
    }

    @Test
    public void testParallelExecution() throws Exception {
        // Submit multiple ranges and verify parallel execution
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 10000),
                FileRange.createFileRange(200000, 10000),
                FileRange.createFileRange(400000, 10000),
                FileRange.createFileRange(600000, 10000));

        long startTime = System.currentTimeMillis();
        stream.readVectored(ranges, ByteBuffer::allocate);

        // Wait for all to complete
        for (FileRange range : ranges) {
            range.getData().get(5, TimeUnit.SECONDS);
        }
        long endTime = System.currentTimeMillis();

        // All should complete
        assertEquals(1, stream.getVectoredReadOperations());
        assertEquals(4, stream.getVectoredRangesRequested());
    }

    @Test
    public void testAdjacentRanges() throws Exception {
        // Adjacent ranges (no gap) should be merged
        FileRange range1 = FileRange.createFileRange(0, 1000);
        FileRange range2 = FileRange.createFileRange(1000, 1000);

        stream.readVectored(Arrays.asList(range1, range2), ByteBuffer::allocate);

        ByteBuffer result1 = range1.getData().get(5, TimeUnit.SECONDS);
        ByteBuffer result2 = range2.getData().get(5, TimeUnit.SECONDS);

        assertNotNull(result1);
        assertNotNull(result2);
        assertEquals(1000, result1.remaining());
        assertEquals(1000, result2.remaining());
    }

    private BmcVectoredFSInputStream createStream(
            ExecutorService streamExecutor, VectoredReadContext context) {
        BmcVectoredFSInputStream created = new BmcVectoredFSInputStream(
                objectStorage,
                fileStatus,
                requestBuilder,
                3,
                statistics,
                streamExecutor,
                context,
                retryMetricsCollector);
        configureFastRetries(created);
        return created;
    }

    private static void configureFastRetries(BmcVectoredFSInputStream stream) {
        Configuration configuration = new Configuration(false);
        configuration.setLong(BmcProperties.READ_RETRY_DELAY_MILLIS.getPropertyName(), 1);
        configuration.setLong(BmcProperties.READ_RETRY_JITTER_MILLIS.getPropertyName(), 0);
        stream.configureReadRetries(new BmcPropertyAccessor(configuration, ""));
    }

    private static void invokeHttpRequestCallback(GetObjectRequest request) {
        if (request.getInvocationCallback() != null) {
            HttpRequest httpRequest = mock(HttpRequest.class);
            when(httpRequest.method()).thenReturn(Method.GET);
            request.getInvocationCallback().intercept(httpRequest);
        }
    }

    private void assertFutureFailsWith(FileRange range, String expectedMessage) throws Exception {
        try {
            range.getData().get(5, TimeUnit.SECONDS);
            fail("Expected range future to fail with: " + expectedMessage);
        } catch (ExecutionException e) {
            Throwable current = e;
            while (current != null
                    && (current.getMessage() == null
                    || !current.getMessage().contains(expectedMessage))) {
                current = current.getCause();
            }
            assertNotNull("Missing exception message: " + expectedMessage, current);
        }
    }

    private void assertFutureHasCause(FileRange range, Class<? extends Throwable> expectedType)
            throws Exception {
        try {
            range.getData().get(5, TimeUnit.SECONDS);
            fail("Expected range future to fail with: " + expectedType.getSimpleName());
        } catch (ExecutionException e) {
            Throwable current = e;
            while (current != null && !expectedType.isInstance(current)) {
                current = current.getCause();
            }
            assertNotNull("Missing exception type: " + expectedType.getSimpleName(), current);
        }
    }

    private static void assertPattern(ByteBuffer buffer, int startOffset) {
        int index = 0;
        while (buffer.hasRemaining()) {
            assertEquals((byte) ((startOffset + index) % 256), buffer.get());
            index++;
        }
        assertEquals(4096, index);
    }

    private static final class PatternInputStream extends java.io.InputStream {
        private int offset;
        private int remaining;
        private final AtomicInteger maxReadRequest;

        private PatternInputStream(int offset, int length, AtomicInteger maxReadRequest) {
            this.offset = offset;
            this.remaining = length;
            this.maxReadRequest = maxReadRequest;
        }

        @Override
        public int read() {
            if (remaining == 0) {
                return -1;
            }
            int value = offset % 256;
            offset++;
            remaining--;
            return value;
        }

        @Override
        public int read(byte[] bytes, int targetOffset, int length) {
            maxReadRequest.updateAndGet(previous -> Math.max(previous, length));
            if (remaining == 0) {
                return -1;
            }
            int count = Math.min(length, remaining);
            for (int i = 0; i < count; i++) {
                bytes[targetOffset + i] = (byte) ((offset + i) % 256);
            }
            offset += count;
            remaining -= count;
            return count;
        }
    }

    private java.util.concurrent.ScheduledExecutorService asyncScheduler;

    private void enableAsync(BmcVectoredFSInputStream target, AsyncRangeGetTransport transport,
            BmcAsyncVectoredAdmissionController admission) {
        if (asyncScheduler == null) asyncScheduler = Executors.newSingleThreadScheduledExecutor();
        target.setAsyncTransport(transport, admission, asyncScheduler,
                () -> new RetryMetricsCollector("READ", 30, 0));
    }

    private void resetStreamWithRetryPolicy(int maxRetries, boolean backoff,
            long delay, long maxDelay, long jitter) throws IOException {
        stream.close();
        stream = new BmcVectoredFSInputStream(objectStorage, fileStatus, requestBuilder,
                maxRetries, statistics, executor, VectoredReadContext.getDefault(), retryMetricsCollector);
        Configuration configuration = new Configuration(false);
        configuration.setBoolean(BmcProperties.READ_RETRY_BACKOFF_ENABLED.getPropertyName(), backoff);
        configuration.setLong(BmcProperties.READ_RETRY_DELAY_MILLIS.getPropertyName(), delay);
        configuration.setLong(BmcProperties.READ_RETRY_MAX_DELAY_MILLIS.getPropertyName(), maxDelay);
        configuration.setLong(BmcProperties.READ_RETRY_JITTER_MILLIS.getPropertyName(), jitter);
        stream.configureReadRetries(new BmcPropertyAccessor(configuration, ""));
    }

    /** Captures timers without running them or waiting for their configured delays. */
    private static final class CapturedRetry {
        private final Runnable command;
        private final long delayMillis;
        private final ScheduledFuture<?> future = mock(ScheduledFuture.class);
        private final CountDownLatch cancelled = new CountDownLatch(1);

        private CapturedRetry(Runnable command, long delay, TimeUnit unit) {
            this.command = command;
            assertEquals(TimeUnit.MILLISECONDS, unit);
            this.delayMillis = delay;
            when(future.cancel(false)).thenAnswer(call -> {
                cancelled.countDown();
                return true;
            });
        }
    }

    private static final class CapturedAsyncRetries {
        private final LinkedBlockingQueue<ControlledGet> requests = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<CapturedRetry> retries = new LinkedBlockingQueue<>();
        private final BmcAsyncVectoredAdmissionController admission =
                new BmcAsyncVectoredAdmissionController(1, 4, 1024);

        private CapturedAsyncRetries(BmcVectoredFSInputStream target) {
            AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
            when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
                ((VectoredReadTarget) call.getArguments()[1]).requestDispatched();
                ControlledGet get = new ControlledGet((GetObjectRequest) call.getArguments()[0],
                        (VectoredReadTarget) call.getArguments()[1], (Integer) call.getArguments()[2]);
                requests.add(get);
                return get.completion;
            });
            ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
            when(scheduler.schedule(any(Runnable.class), org.mockito.Matchers.anyLong(), any(TimeUnit.class)))
                    .thenAnswer(call -> {
                        CapturedRetry retry = new CapturedRetry((Runnable) call.getArguments()[0],
                                (Long) call.getArguments()[1], (TimeUnit) call.getArguments()[2]);
                        retries.add(retry);
                        return retry.future;
                    });
            target.setAsyncTransport(transport, admission, scheduler,
                    () -> new RetryMetricsCollector("READ", 30, 0));
        }

        private ControlledGet takeRequest() throws InterruptedException {
            ControlledGet get = requests.poll(5, TimeUnit.SECONDS);
            assertNotNull("Expected an async GET", get);
            return get;
        }

        private CapturedRetry takeRetry(long expectedDelay) throws InterruptedException {
            CapturedRetry retry = retries.poll(5, TimeUnit.SECONDS);
            assertNotNull("Expected a scheduled retry", retry);
            assertEquals(expectedDelay, retry.delayMillis);
            return retry;
        }
    }

    @Test
    public void testAsyncBodyRetriesUseConfiguredFixedDelayAndStopAtLimit() throws Exception {
        resetStreamWithRetryPolicy(3, false, 5000, 5000, 0);
        CapturedAsyncRetries captured = new CapturedAsyncRetries(stream);
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        for (int i = 0; i < 3; i++) {
            captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
            captured.takeRetry(5000).command.run();
        }
        captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
        assertFutureHasCause(range, EOFException.class);
        assertTrue(captured.retries.isEmpty());
        assertEquals(4, stream.getVectoredGetRequests());
        assertEquals(0, statistics.getBytesRead());
    }

    @Test
    public void testAsyncBodyRetriesUseConfiguredBackoffAndMaximum() throws Exception {
        resetStreamWithRetryPolicy(3, true, 1000, 2500, 0);
        CapturedAsyncRetries captured = new CapturedAsyncRetries(stream);
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        for (long expectedDelay : new long[] {1000, 2000, 2500}) {
            captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
            captured.takeRetry(expectedDelay).command.run();
        }
        captured.takeRequest().succeed();
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(4, stream.getVectoredGetRequests());
    }

    @Test
    public void testAsyncBodyRetryBackoffSaturatesAtLargestSupportedDelay() throws Exception {
        long maxDelay = Long.MAX_VALUE / 1_000_000L;
        long initialDelay = maxDelay / 2 + 1;
        resetStreamWithRetryPolicy(3, true, initialDelay, maxDelay, 0);
        CapturedAsyncRetries captured = new CapturedAsyncRetries(stream);
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        for (long expectedDelay : new long[] {initialDelay, maxDelay, maxDelay}) {
            captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
            captured.takeRetry(expectedDelay).command.run();
        }
        captured.takeRequest().succeed();
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
    }

    @Test
    public void testAsyncStatusRetriesPreserveRetryAfterAndUseConfiguredFallback() throws Exception {
        resetStreamWithRetryPolicy(-1, false, 5000, 5000, 0);
        CapturedAsyncRetries captured = new CapturedAsyncRetries(stream);
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        long[] retryAfter = {-1, 0, 12000, Long.MAX_VALUE};
        long[] expectedDelays = {5000, 0, 12000, 30000};
        for (int i = 0; i < retryAfter.length; i++) {
            captured.takeRequest().completion.completeExceptionally(
                    new OciNettyRangeGetTransport.RangeGetStatusException(503, retryAfter[i]));
            captured.takeRetry(expectedDelays[i]).command.run();
        }
        captured.takeRequest().succeed();
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(5, stream.getVectoredGetRequests());
    }

    @Test
    public void testAsyncConfiguredUnlimitedBodyRetriesCanBeCancelled() throws Exception {
        for (boolean close : new boolean[] {false, true}) {
            resetStreamWithRetryPolicy(-1, false, 5000, 5000, 0);
            CapturedAsyncRetries captured = new CapturedAsyncRetries(stream);
            FileRange range = FileRange.createFileRange(0, 2);
            AtomicInteger releases = new AtomicInteger();
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                    ignored -> releases.incrementAndGet());
            // Go past the normal three-retry limit before cancelling a scheduled retry.
            for (int i = 0; i < 4; i++) {
                captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
                captured.takeRetry(5000).command.run();
            }
            captured.takeRequest().completion.completeExceptionally(new EOFException("Truncated response"));
            CapturedRetry pending = captured.takeRetry(5000);
            if (close) {
                stream.close();
            } else {
                stream.unbuffer();
            }
            assertFutureHasCause(range, InterruptedIOException.class);
            assertTrue("Scheduled retry was not cancelled", pending.cancelled.await(5, TimeUnit.SECONDS));
            // A callback already taken by the scheduler must also observe cancellation.
            pending.command.run();
            assertTrue(captured.requests.isEmpty());
            assertEquals(5, stream.getVectoredGetRequests());
            assertEquals(1, releases.get());
            assertEquals(0, captured.admission.snapshot().activeRequests);
        }
    }

    private AsyncRangeGetTransport successfulTransport(AtomicInteger requests) {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            VectoredReadTarget target = (VectoredReadTarget) call.getArguments()[1];
            target.requestDispatched();
            requests.incrementAndGet();
            GetObjectRequest request = (GetObjectRequest) call.getArguments()[0];
            int start = request.getRange().getStartByte().intValue();
            int length = (Integer) call.getArguments()[2];
            target.write(ByteBuffer.wrap(TEST_DATA, start, length));
            return CompletableFuture.completedFuture(null);
        });
        return transport;
    }

    private static void eventually(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) Thread.sleep(5);
        assertTrue("Condition did not become true", condition.getAsBoolean());
    }

    @Test
    public void testSdkAndAsyncShareMergeBoundariesAndHadoopStatistics() throws Exception {
        for (int[] layout : new int[][] {{0, 2, 2}, {4, 6, 2}, {4, 5, 1}}) {
            for (boolean async : new boolean[] {false, true}) {
                stream.close();
                FileSystem.Statistics counters = new FileSystem.Statistics("oci");
                stream = new BmcVectoredFSInputStream(objectStorage, fileStatus, requestBuilder,
                        3, counters, executor, VectoredReadContext.builder()
                                .minSeekForVectorReads(layout[0]).maxReadSizeForVectorReads(64).build(),
                        retryMetricsCollector);
                AtomicInteger requests = new AtomicInteger();
                if (async) enableAsync(stream, successfulTransport(requests),
                        new BmcAsyncVectoredAdmissionController(4, 64, 1024));
                List<FileRange> ranges = Arrays.asList(FileRange.createFileRange(0, 2),
                        FileRange.createFileRange(layout[1], 2));
                stream.readVectored(ranges, ByteBuffer::allocate);
                for (FileRange range : ranges) {
                    ByteBuffer buffer = range.getData().get(5, TimeUnit.SECONDS);
                    assertEquals(TEST_DATA[(int) range.getOffset()], buffer.get());
                }
                assertEquals(Long.valueOf(layout[2]), stream.getIOStatistics().counters()
                        .get(STREAM_READ_VECTORED_COMBINED_RANGES));
                assertEquals(layout[2], stream.getVectoredGetRequests());
                assertEquals(1, stream.getVectoredReadOperations());
                assertEquals(2, stream.getVectoredRangesRequested());
                assertEquals(layout[2] == 1 ? 7 : 4, counters.getBytesRead());
                if (async) assertEquals(layout[2], requests.get());
            }
        }
    }

    private static final class ControlledTransport implements AsyncRangeGetTransport {
        private final ConcurrentLinkedQueue<ControlledGet> requests = new ConcurrentLinkedQueue<>();
        private final AtomicInteger count = new AtomicInteger();
        @Override
        public CompletableFuture<Void> read(GetObjectRequest request, VectoredReadTarget target,
                int length, VectoredRangeReadTimings timings) {
            target.requestDispatched();
            ControlledGet get = new ControlledGet(request, target, length);
            requests.add(get);
            count.incrementAndGet();
            return get.completion;
        }
        @Override
        public void close() {}
        private ControlledGet take() throws Exception {
            eventually(() -> !requests.isEmpty());
            return requests.remove();
        }
    }

    private static final class ControlledGet {
        private final GetObjectRequest request;
        private final VectoredReadTarget target;
        private final int length;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private ControlledGet(GetObjectRequest request, VectoredReadTarget target, int length) {
            this.request = request;
            this.target = target;
            this.length = length;
        }
        private void succeed() throws Exception {
            int start = request.getRange().getStartByte().intValue();
            target.write(ByteBuffer.wrap(TEST_DATA, start, length));
            completion.complete(null);
        }
    }

    @Test
    public void testAsyncPreservesStreamConcurrencyAcrossBatches() throws Exception {
        stream.close();
        stream = createStream(executor, VectoredReadContext.builder()
                .minSeekForVectorReads(0).activeRangeReads(1).build());
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 64, 1024));
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(8, 2);
        stream.readVectored(Collections.singletonList(first), ByteBuffer::allocate);
        ControlledGet firstGet = transport.take();
        stream.readVectored(Collections.singletonList(second), ByteBuffer::allocate);
        assertEquals(1, transport.count.get());
        firstGet.succeed();
        transport.take().succeed();
        first.getData().get(5, TimeUnit.SECONDS);
        second.getData().get(5, TimeUnit.SECONDS);
        assertEquals(2, transport.count.get());
    }

    @Test
    public void testAsyncByteBudgetIsSharedAcrossStreams() throws Exception {
        ControlledTransport transport = new ControlledTransport();
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(4, 4, 4);
        enableAsync(stream, transport, admission);
        try (BmcVectoredFSInputStream other = createStream(executor, VectoredReadContext.getDefault())) {
            enableAsync(other, transport, admission);
            FileRange first = FileRange.createFileRange(0, 4);
            FileRange second = FileRange.createFileRange(8, 4);
            AtomicInteger allocations = new AtomicInteger();
            stream.readVectored(Collections.singletonList(first), ByteBuffer::allocate);
            ControlledGet firstGet = transport.take();
            other.readVectored(Collections.singletonList(second), size -> {
                allocations.incrementAndGet();
                return ByteBuffer.allocate(size);
            });
            eventually(() -> admission.snapshot().pendingRequests == 1);
            assertEquals(0, allocations.get());
            firstGet.succeed();
            transport.take().succeed();
            second.getData().get(5, TimeUnit.SECONDS);
            eventually(() -> admission.snapshot().activeRequests == 0);
            assertEquals(1, allocations.get());
        }
    }

    @Test
    public void testAsyncRejectsOversizedPhysicalReadBeforeAllocation() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        enableAsync(stream, successfulTransport(requests),
                new BmcAsyncVectoredAdmissionController(4, 4, 1));
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger allocations = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), size -> {
            allocations.incrementAndGet();
            return ByteBuffer.allocate(size);
        });
        assertFutureHasCause(range, IllegalArgumentException.class);
        assertEquals(0, allocations.get());
        assertEquals(0, requests.get());
    }

    @Test
    public void testAsyncMergedChunksDiscardGapsAndPreserveBufferPosition() throws Exception {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            VectoredReadTarget target = (VectoredReadTarget) call.getArguments()[1];
            target.requestDispatched();
            target.write(ByteBuffer.wrap(new byte[] {0, 1, 2}));
            target.write(ByteBuffer.wrap(new byte[] {3, 4}));
            target.write(ByteBuffer.wrap(new byte[] {5, 6}));
            return CompletableFuture.completedFuture(null);
        });
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 64, 1024));
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(5, 2);
        stream.readVectored(Arrays.asList(first, second), size -> {
            ByteBuffer buffer = ByteBuffer.allocate(size + 3);
            buffer.position(3);
            return buffer;
        });
        ByteBuffer a = first.getData().get(5, TimeUnit.SECONDS);
        ByteBuffer b = second.getData().get(5, TimeUnit.SECONDS);
        assertEquals(3, a.position());
        assertEquals(0, a.get());
        assertEquals(5, b.get());
        assertEquals(3, stream.getVectoredBytesDiscarded());
    }

    @Test
    public void testAsyncAllocatorFailureReleasesEarlierBuffersAndAdmission() throws Exception {
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(4, 4, 1024);
        AtomicInteger requests = new AtomicInteger();
        enableAsync(stream, successfulTransport(requests), admission);
        AtomicInteger allocations = new AtomicInteger();
        AtomicInteger releases = new AtomicInteger();
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(5, 2);
        stream.readVectored(Arrays.asList(first, second), size -> {
            if (allocations.incrementAndGet() == 2) throw new IllegalStateException("allocator failed");
            return ByteBuffer.allocate(size);
        }, ignored -> releases.incrementAndGet());
        assertFutureHasCause(first, IllegalStateException.class);
        assertFutureHasCause(second, IllegalStateException.class);
        eventually(() -> admission.snapshot().activeRequests == 0);
        assertEquals(1, releases.get());
        assertEquals(0, requests.get());
    }

    @Test
    public void testAsyncShortResponseFailsAllRangesAndReleasesBuffersOnce() throws Exception {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            VectoredReadTarget target = (VectoredReadTarget) call.getArguments()[1];
            target.requestDispatched();
            target.write(ByteBuffer.wrap(new byte[] {0}));
            return CompletableFuture.completedFuture(null);
        });
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(4, 4, 1024);
        enableAsync(stream, transport, admission);
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(5, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        assertFutureHasCause(first, IOException.class);
        assertFutureHasCause(second, IOException.class);
        assertEquals(2, releases.get());
        assertEquals(0, statistics.getBytesRead());
        eventually(() -> admission.snapshot().activeRequests == 0);
    }

    @Test
    public void testAsyncRetriesResetDestinationAndCountBytesOnce() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            VectoredReadTarget target = (VectoredReadTarget) call.getArguments()[1];
            target.requestDispatched();
            if (attempts.incrementAndGet() == 1) {
                target.write(ByteBuffer.wrap(new byte[] {99}));
                CompletableFuture<Void> failed = new CompletableFuture<>();
                failed.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(503, 0));
                return failed;
            }
            target.write(ByteBuffer.wrap(new byte[] {0, 1}));
            return CompletableFuture.completedFuture(null);
        });
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertEquals(0, range.getData().get(5, TimeUnit.SECONDS).get());
        assertEquals(2, attempts.get());
        assertEquals(2, statistics.getBytesRead());
        assertEquals(2, stream.getVectoredGetRequests());
        verify(objectStorage, never()).getObject(any(GetObjectRequest.class));
    }

    @Test
    public void testAsyncUnlimitedAndFiniteRetryLimitsPreserveZeroDisablingRetries() throws Exception {
        for (int retryLimit : new int[] {-1, 0, 2}) {
            stream.close();
            statistics = new FileSystem.Statistics("oci");
            stream = new BmcVectoredFSInputStream(objectStorage, fileStatus, requestBuilder,
                    retryLimit, statistics, executor, VectoredReadContext.getDefault(), retryMetricsCollector);
            AtomicInteger attempts = new AtomicInteger();
            AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
            when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
                ((VectoredReadTarget) call.getArguments()[1]).requestDispatched();
                if (attempts.incrementAndGet() == 1) {
                    CompletableFuture<Void> failed = new CompletableFuture<>();
                    failed.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(503, 0));
                    return failed;
                }
                ((VectoredReadTarget) call.getArguments()[1]).write(ByteBuffer.wrap(new byte[] {0, 1}));
                return CompletableFuture.completedFuture(null);
            });
            enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            FileRange range = FileRange.createFileRange(0, 2);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            if (retryLimit == 0) {
                assertFutureHasCause(range, OciNettyRangeGetTransport.RangeGetStatusException.class);
                assertEquals(1, attempts.get());
                assertEquals(0, statistics.getBytesRead());
            } else {
                ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                assertEquals(2, result.remaining());
                assertEquals(0, result.get());
                assertEquals(1, result.get());
                assertEquals(2, attempts.get());
                assertEquals(2, statistics.getBytesRead());
            }
        }
    }

    @Test
    public void testAsyncUnlimitedRetriesRemainCancellableDuringBackoff() throws Exception {
        for (boolean close : new boolean[] {false, true}) {
            stream.close();
            if (asyncScheduler != null) {
                asyncScheduler.shutdownNow();
            }
            java.util.concurrent.ScheduledThreadPoolExecutor scheduler =
                    new java.util.concurrent.ScheduledThreadPoolExecutor(1);
            scheduler.setRemoveOnCancelPolicy(true);
            asyncScheduler = scheduler;
            stream = new BmcVectoredFSInputStream(objectStorage, fileStatus, requestBuilder,
                    -1, statistics, executor, VectoredReadContext.getDefault(), retryMetricsCollector);
            AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
            CompletableFuture<Void> failed = new CompletableFuture<>();
            failed.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(503, 30_000));
            when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
                ((VectoredReadTarget) call.getArguments()[1]).requestDispatched();
                return failed;
            });
            BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(1, 4, 1024);
            enableAsync(stream, transport, admission);
            FileRange range = FileRange.createFileRange(0, 2);
            AtomicInteger releases = new AtomicInteger();
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                    ignored -> releases.incrementAndGet());
            eventually(() -> scheduler.getQueue().size() == 1);
            if (close) {
                stream.close();
            } else {
                stream.unbuffer();
            }
            assertFutureHasCause(range, InterruptedIOException.class);
            eventually(() -> scheduler.getQueue().isEmpty() && admission.snapshot().activeRequests == 0);
            assertEquals(1, releases.get());
            assertEquals(1, stream.getVectoredGetRequests());
        }
    }

    @Test
    public void testAsyncDoesNotRetryPermanentHttpFailure() throws Exception {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        CompletableFuture<Void> failed = new CompletableFuture<>();
        failed.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(403, 0));
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            ((VectoredReadTarget) call.getArguments()[1]).requestDispatched();
            return failed;
        });
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        assertFutureHasCause(range, OciNettyRangeGetTransport.RangeGetStatusException.class);
        assertEquals(1, stream.getVectoredGetRequests());
        assertEquals(1, releases.get());
    }

    @Test
    public void testAsyncPreservesOpenEtagAndMapsPreconditionFailure() throws Exception {
        stream.close();
        FileStatus pinned = new BmcFileStatus(FILE_LENGTH, false, 1, 0, 0,
                new Path("/test"), "pinned");
        stream = new BmcVectoredFSInputStream(objectStorage, pinned, requestBuilder, 3,
                statistics, executor, VectoredReadContext.getDefault(), retryMetricsCollector);
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        ControlledGet get = transport.take();
        assertEquals("pinned", get.request.getIfMatch());
        get.completion.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(412, 0));
        assertFutureHasCause(range, BmcRemoteFileChangedException.class);
        assertEquals(1, stream.getChangeDetectionViolations());
        assertEquals(1, stream.getVectoredGetRequests());
    }

    @Test
    public void testAsyncUnbufferCancelsRequestsAndCanBeReused() throws Exception {
        ControlledTransport transport = new ControlledTransport();
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(4, 4, 1024);
        enableAsync(stream, transport, admission);
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        ControlledGet first = transport.take();
        stream.unbuffer();
        assertFutureHasCause(range, InterruptedIOException.class);
        assertTrue(first.completion.isCancelled());
        assertEquals(1, releases.get());
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        transport.take().succeed();
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
        eventually(() -> admission.snapshot().activeRequests == 0);
    }

    @Test
    public void testCancelledRangeReuseKeepsLateFailureOnOriginalFuture() throws Exception {
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        ControlledGet old = transport.take();
        CompletableFuture<ByteBuffer> original = range.getData();
        original.cancel(false);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        ControlledGet replacement = transport.take();
        CompletableFuture<ByteBuffer> current = range.getData();
        old.completion.completeExceptionally(new IOException("late old failure"));
        eventually(() -> releases.get() == 1);
        assertFalse(current.isDone());
        replacement.succeed();
        assertEquals(2, current.get(5, TimeUnit.SECONDS).remaining());
        assertTrue(original.isCancelled());
    }

    @Test
    public void testAsyncCallbackCanWaitForQueuedRangeWithOneStreamSlot() throws Exception {
        stream.close();
        stream = createStream(executor, VectoredReadContext.builder()
                .minSeekForVectorReads(0).activeRangeReads(1).build());
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(8, 2);
        stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);
        ControlledGet firstGet = transport.take();
        CompletableFuture<Integer> callback = first.getData().thenApply(buffer -> {
            try {
                return second.getData().get(5, TimeUnit.SECONDS).remaining();
            } catch (Exception failure) {
                throw new RuntimeException(failure);
            }
        });
        firstGet.succeed();
        transport.take().succeed();
        assertEquals(Integer.valueOf(2), callback.get(5, TimeUnit.SECONDS));
    }

    @Test
    public void testSdkCallbackCanWaitForQueuedRangeWithOneReadWorker() throws Exception {
        assertSdkCallbackCanWaitForAnotherRange(0, 2);
    }

    @Test
    public void testSdkCallbackCanWaitForMergedSiblingWithOneReadWorker() throws Exception {
        assertSdkCallbackCanWaitForAnotherRange(16, 1);
    }

    private void assertSdkCallbackCanWaitForAnotherRange(int minSeek, int expectedGets)
            throws Exception {
        useSingleReadWorker(minSeek);
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch respond = gateSdkReads(requestStarted, false);
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(8, 2);
        try {
            stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
            CompletableFuture<Integer> callback = waitForRangeInCallback(first, second);
            respond.countDown();
            assertEquals(Integer.valueOf(2), callback.get(5, TimeUnit.SECONDS));
            assertEquals(expectedGets, stream.getVectoredGetRequests());
        } finally {
            respond.countDown();
        }
    }

    @Test
    public void testAsyncCallbackCanWaitForMergedSiblingWithOneReadWorker() throws Exception {
        useSingleReadWorker(16);
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(8, 2);
        stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);
        ControlledGet get = transport.take();
        CompletableFuture<Integer> callback = waitForRangeInCallback(first, second);
        get.succeed();
        assertEquals(Integer.valueOf(2), callback.get(5, TimeUnit.SECONDS));
        assertEquals(1, transport.count.get());
    }

    @Test
    public void testFailureCallbackCanWaitForMergedSiblingOnBothTransports() throws Exception {
        for (boolean async : new boolean[] {false, true}) {
            useSingleReadWorker(16);
            ControlledTransport transport = new ControlledTransport();
            CountDownLatch requestStarted = new CountDownLatch(1);
            CountDownLatch respond = gateSdkReads(requestStarted, true);
            if (async) {
                enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            }
            FileRange first = FileRange.createFileRange(0, 2);
            FileRange second = FileRange.createFileRange(8, 2);
            AtomicInteger releases = new AtomicInteger();
            try {
                stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate,
                        ignored -> releases.incrementAndGet());
                ControlledGet get = async ? transport.take() : null;
                if (!async) assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
                CompletableFuture<Boolean> callback = first.getData().handle((buffer, failure) -> {
                    assertNotNull(failure);
                    try {
                        return second.getData().handle((otherBuffer, otherFailure) -> otherFailure != null)
                                .get(5, TimeUnit.SECONDS);
                    } catch (Exception error) {
                        throw new RuntimeException(error);
                    }
                });
                if (async) {
                    get.completion.completeExceptionally(
                            new OciNettyRangeGetTransport.RangeGetStatusException(403, 0));
                } else {
                    respond.countDown();
                }
                assertTrue(callback.get(5, TimeUnit.SECONDS));
                assertEquals(2, releases.get());
                assertEquals(1, stream.getVectoredGetRequests());
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    public void testMergedPublicationReleasesCancelledBufferOnceDuringCallbackClose() throws Exception {
        for (boolean async : new boolean[] {false, true}) {
            useSingleReadWorker(32);
            ControlledTransport transport = new ControlledTransport();
            CountDownLatch requestStarted = new CountDownLatch(1);
            CountDownLatch respond = gateSdkReads(requestStarted, false);
            if (async) {
                enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            }
            FileRange first = FileRange.createFileRange(0, 2);
            FileRange cancelled = FileRange.createFileRange(8, 2);
            FileRange last = FileRange.createFileRange(16, 2);
            ConcurrentLinkedQueue<ByteBuffer> allocated = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<ByteBuffer> released = new ConcurrentLinkedQueue<>();
            try {
                stream.readVectored(Arrays.asList(first, cancelled, last), size -> {
                    ByteBuffer buffer = ByteBuffer.allocate(size);
                    allocated.add(buffer);
                    return buffer;
                }, released::add);
                ControlledGet get = async ? transport.take() : null;
                if (!async) assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
                assertTrue(cancelled.getData().cancel(false));
                CompletableFuture<Integer> callback = first.getData().thenApply(buffer -> {
                    try {
                        stream.close();
                        return last.getData().get(5, TimeUnit.SECONDS).remaining();
                    } catch (Exception failure) {
                        throw new RuntimeException(failure);
                    }
                });
                if (async) get.succeed();
                else respond.countDown();
                assertEquals(Integer.valueOf(2), callback.get(5, TimeUnit.SECONDS));
                eventually(() -> released.size() == 1);
                assertEquals(3, allocated.size());
                org.junit.Assert.assertSame(allocated.toArray()[1], released.peek());
                assertTrue(cancelled.getData().isCancelled());
                stream.close();
                assertEquals(1, released.size());
            } finally {
                respond.countDown();
            }
        }
    }

    @Test
    public void testBatchRemainsActiveUntilCompletionCallbacksReturn() throws Exception {
        for (boolean async : new boolean[] {false, true}) {
            useSingleReadWorker(16);
            AtomicInteger completedBatches = new AtomicInteger();
            stream.setRangeGetMetricsListener(new com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener() {
                public void recordRangeGet(long elapsed, long bytes, Exception failure,
                        int retries, int retry503, int retry429) {}
                public void recordVectoredBatchReadyTime(long elapsed, Exception failure) {
                    completedBatches.incrementAndGet();
                }
            });
            ControlledTransport transport = new ControlledTransport();
            CountDownLatch requestStarted = new CountDownLatch(1);
            CountDownLatch respond = gateSdkReads(requestStarted, false);
            if (async) {
                enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
            }
            CompletableFuture<Void> resumeCallback = new CompletableFuture<>();
            CompletableFuture<Void> callbackStarted = new CompletableFuture<>();
            FileRange range = FileRange.createFileRange(0, 2);
            try {
                stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
                ControlledGet get = async ? transport.take() : null;
                if (!async) assertTrue(requestStarted.await(5, TimeUnit.SECONDS));
                CompletableFuture<Void> callback = range.getData().thenAccept(buffer -> {
                    callbackStarted.complete(null);
                    try {
                        resumeCallback.get(5, TimeUnit.SECONDS);
                    } catch (Exception failure) {
                        throw new RuntimeException(failure);
                    }
                });
                if (async) get.succeed();
                else respond.countDown();
                callbackStarted.get(5, TimeUnit.SECONDS);
                assertEquals(0, completedBatches.get());
                resumeCallback.complete(null);
                callback.get(5, TimeUnit.SECONDS);
                eventually(() -> completedBatches.get() == 1);
            } finally {
                resumeCallback.complete(null);
                respond.countDown();
            }
        }
    }

    private void useSingleReadWorker(int minSeek) throws Exception {
        stream.close();
        executor.shutdown();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        executor = Executors.newSingleThreadExecutor();
        stream = createStream(executor, VectoredReadContext.builder()
                .minSeekForVectorReads(minSeek).activeRangeReads(1).build());
    }

    private CountDownLatch gateSdkReads(CountDownLatch started, boolean failRead) {
        CountDownLatch respond = new CountDownLatch(1);
        doAnswer(call -> {
            GetObjectRequest request = (GetObjectRequest) call.getArguments()[0];
            invokeHttpRequestCallback(request);
            started.countDown();
            assertTrue(respond.await(5, TimeUnit.SECONDS));
            if (failRead) throw new BmcException(403, "Forbidden", "Denied", "request-id");
            int start = request.getRange().getStartByte().intValue();
            int end = request.getRange().getEndByte().intValue() + 1;
            return GetObjectResponse.builder().contentLength((long) (end - start))
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(TEST_DATA, start, end)))
                    .build();
        }).when(objectStorage).getObject(any(GetObjectRequest.class));
        return respond;
    }

    private CompletableFuture<Integer> waitForRangeInCallback(FileRange first, FileRange second) {
        return first.getData().thenApply(buffer -> {
            try {
                return second.getData().get(5, TimeUnit.SECONDS).remaining();
            } catch (Exception failure) {
                throw new RuntimeException(failure);
            }
        });
    }

    @Test
    public void testCloseWhileAllocatorRunsRetainsBudgetUntilBufferReleased() throws Exception {
        ControlledTransport transport = new ControlledTransport();
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(1, 4, 2);
        enableAsync(stream, transport, admission);
        CountDownLatch allocating = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        FileRange range = FileRange.createFileRange(0, 2);
        try (BmcVectoredFSInputStream other = createStream(executor, VectoredReadContext.getDefault())) {
            enableAsync(other, transport, admission);
            stream.readVectored(Collections.singletonList(range), size -> {
                allocating.countDown();
                try { assertTrue(resume.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { throw new RuntimeException(e); }
                return ByteBuffer.allocate(size);
            }, ignored -> releases.incrementAndGet());
            assertTrue(allocating.await(5, TimeUnit.SECONDS));
            stream.close();
            AtomicInteger nextAllocations = new AtomicInteger();
            FileRange next = FileRange.createFileRange(8, 2);
            other.readVectored(Collections.singletonList(next), size -> {
                assertEquals(1, releases.get());
                nextAllocations.incrementAndGet();
                return ByteBuffer.allocate(size);
            });
            eventually(() -> admission.snapshot().pendingRequests == 1);
            assertEquals(0, nextAllocations.get());
            resume.countDown();
            assertFutureHasCause(range, InterruptedIOException.class);
            transport.take().succeed();
            next.getData().get(5, TimeUnit.SECONDS);
            assertEquals(1, nextAllocations.get());
        } finally {
            resume.countDown();
        }
    }

    @Test
    public void testAsyncCancellationRejectsLateTransportPublication() throws Exception {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            entered.countDown();
            assertTrue(resume.await(5, TimeUnit.SECONDS));
            return pending;
        });
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            stream.close();
            assertFutureHasCause(range, InterruptedIOException.class);
        } finally {
            resume.countDown();
        }
        eventually(pending::isCancelled);
    }

    @Test
    public void testAsyncZeroLengthRangeAvoidsTransport() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        enableAsync(stream, successfulTransport(requests), new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 0);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertEquals(0, range.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(0, requests.get());
    }

    @Test
    public void testAsyncMetricsFailureDoesNotChangeSuccessfulRead() throws Exception {
        stream.setRangeGetMetricsListener(new com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener() {
            public void recordRangeGet(long elapsed, long bytes, Exception failure,
                    int retries, int retry503, int retry429) {}
            public void recordVectoredRangeQueueWait(long elapsed) { throw new IllegalStateException("metrics"); }
            public void recordVectoredRangeGet(long elapsed, long bytes, Exception failure,
                    int retries, int retry503, int retry429) { throw new IllegalStateException("metrics"); }
        });
        enableAsync(stream, successfulTransport(new AtomicInteger()),
                new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
    }

    @Test
    public void testPendingAsyncHttpDoesNotOccupyDispatchExecutor() throws Exception {
        stream.close();
        executor.shutdownNow();
        executor = Executors.newSingleThreadExecutor();
        stream = createStream(executor, VectoredReadContext.getDefault());
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        ControlledGet pending = transport.take();
        assertEquals(Integer.valueOf(42), executor.submit(() -> 42).get(5, TimeUnit.SECONDS));
        pending.succeed();
        range.getData().get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testAsyncQueueRejectionDoesNotAllocateOrLeakCapacity() throws Exception {
        stream.close();
        stream = createStream(executor, VectoredReadContext.builder().minSeekForVectorReads(0).build());
        ControlledTransport transport = new ControlledTransport();
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(1, 1, 1024);
        enableAsync(stream, transport, admission);
        List<FileRange> ranges = Arrays.asList(FileRange.createFileRange(0, 2),
                FileRange.createFileRange(8, 2), FileRange.createFileRange(16, 2));
        AtomicInteger allocations = new AtomicInteger();
        stream.readVectored(ranges, size -> {
            allocations.incrementAndGet();
            return ByteBuffer.allocate(size);
        });
        ControlledGet first = transport.take();
        eventually(() -> ranges.stream().anyMatch(range -> range.getData().isCompletedExceptionally()));
        assertEquals(1, allocations.get());
        assertEquals(1, admission.snapshot().pendingRequests);
        first.succeed();
        transport.take().succeed();
        eventually(() -> ranges.stream().allMatch(range -> range.getData().isDone()));
        assertEquals(1, ranges.stream().filter(range -> range.getData().isCompletedExceptionally()).count());
        assertEquals(2, allocations.get());
        eventually(() -> admission.snapshot().activeRequests == 0 && admission.snapshot().pendingRequests == 0);
    }

    @Test
    public void testAsyncCloseCancelsDelayedRetry() throws Exception {
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        CompletableFuture<Void> failed = new CompletableFuture<>();
        failed.completeExceptionally(new OciNettyRangeGetTransport.RangeGetStatusException(503, 30_000));
        when(transport.read(any(), any(), org.mockito.Matchers.anyInt(), any())).thenAnswer(call -> {
            ((VectoredReadTarget) call.getArguments()[1]).requestDispatched();
            return failed;
        });
        java.util.concurrent.ScheduledThreadPoolExecutor scheduler =
                new java.util.concurrent.ScheduledThreadPoolExecutor(1);
        scheduler.setRemoveOnCancelPolicy(true);
        asyncScheduler = scheduler;
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(1, 4, 1024);
        enableAsync(stream, transport, admission);
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        eventually(() -> scheduler.getQueue().size() == 1);
        stream.close();
        assertFutureHasCause(range, InterruptedIOException.class);
        eventually(() -> scheduler.getQueue().isEmpty());
        assertEquals(1, releases.get());
        assertEquals(1, stream.getVectoredGetRequests());
        assertEquals(0, admission.snapshot().activeRequests);
    }

    @Test
    public void testAsyncCloseCancelsQueuedAdmissionWithoutAllocating() throws Exception {
        ControlledTransport transport = new ControlledTransport();
        BmcAsyncVectoredAdmissionController admission = new BmcAsyncVectoredAdmissionController(1, 4, 1024);
        enableAsync(stream, transport, admission);
        try (BmcVectoredFSInputStream other = createStream(executor, VectoredReadContext.getDefault())) {
            enableAsync(other, transport, admission);
            FileRange first = FileRange.createFileRange(0, 2);
            stream.readVectored(Collections.singletonList(first), ByteBuffer::allocate);
            ControlledGet inFlight = transport.take();
            FileRange queued = FileRange.createFileRange(8, 2);
            AtomicInteger allocations = new AtomicInteger();
            other.readVectored(Collections.singletonList(queued), size -> {
                allocations.incrementAndGet();
                return ByteBuffer.allocate(size);
            });
            eventually(() -> admission.snapshot().pendingRequests == 1);
            other.close();
            assertFutureHasCause(queued, InterruptedIOException.class);
            assertEquals(0, allocations.get());
            inFlight.succeed();
            first.getData().get(5, TimeUnit.SECONDS);
            eventually(() -> admission.snapshot().pendingRequests == 0 && admission.snapshot().activeRequests == 0);
        }
    }

    @Test
    public void testAsyncMalformedAllocatorResultsReleaseOnce() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        enableAsync(stream, successfulTransport(requests), new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        for (boolean undersized : new boolean[] {false, true}) {
            FileRange range = FileRange.createFileRange(0, 2);
            AtomicInteger releases = new AtomicInteger();
            stream.readVectored(Collections.singletonList(range), size -> undersized
                    ? ByteBuffer.allocate(size - 1) : null, ignored -> releases.incrementAndGet());
            assertFutureHasCause(range, IOException.class);
            assertEquals(undersized ? 1 : 0, releases.get());
        }
        assertEquals(0, requests.get());
    }

    @Test
    public void testAsyncValidationAndLimitsUseExistingPlannerBeforeAllocation() throws Exception {
        stream.close();
        stream = createStream(executor, VectoredReadContext.builder().minSeekForVectorReads(0)
                .maxRangesPerRequest(2).maxTotalRequestedBytes(3).maxPhysicalReads(1).build());
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger allocations = new AtomicInteger();
        enableAsync(stream, successfulTransport(requests), new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        List<List<FileRange>> invalid = Arrays.asList(
                Arrays.asList(FileRange.createFileRange(0, 1), FileRange.createFileRange(8, 1),
                        FileRange.createFileRange(16, 1)),
                Arrays.asList(FileRange.createFileRange(0, 2), FileRange.createFileRange(8, 2)),
                Arrays.asList(FileRange.createFileRange(0, 1), FileRange.createFileRange(8, 1)),
                Arrays.asList(FileRange.createFileRange(0, 2), FileRange.createFileRange(1, 1)));
        for (List<FileRange> ranges : invalid) {
            try {
                stream.readVectored(ranges, size -> { allocations.incrementAndGet(); return ByteBuffer.allocate(size); });
                fail("Expected existing vectored validation to reject the call");
            } catch (IllegalArgumentException expected) {
                for (FileRange range : ranges) assertTrue(range.getData().isCompletedExceptionally());
            }
        }
        assertEquals(0, allocations.get());
        assertEquals(0, requests.get());
    }

    @Test
    public void testAsyncSuccessfulDeliveryIsClaimedBeforeMetricsAndConcurrentClose() throws Exception {
        CountDownLatch recording = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        stream.setRangeGetMetricsListener(new com.oracle.bmc.hdfs.monitoring.RangeGetMetricsListener() {
            public void recordRangeGet(long elapsed, long bytes, Exception failure,
                    int retries, int retry503, int retry429) {}
            public void recordVectoredRangeGet(long elapsed, long bytes, Exception failure,
                    int retries, int retry503, int retry429) {
                recording.countDown();
                try { assertTrue(resume.await(5, TimeUnit.SECONDS)); }
                catch (InterruptedException e) { throw new RuntimeException(e); }
            }
        });
        ControlledTransport transport = new ControlledTransport();
        enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange range = FileRange.createFileRange(0, 2);
        AtomicInteger releases = new AtomicInteger();
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                ignored -> releases.incrementAndGet());
        try {
            transport.take().succeed();
            assertTrue(recording.await(5, TimeUnit.SECONDS));
            stream.close();
        } finally {
            resume.countDown();
        }
        assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
        assertEquals(0, releases.get());
        assertEquals(2, statistics.getBytesRead());
    }

    @Test
    public void testAsyncUsesCallerDirectBuffersWithoutIntermediateMergedAllocation() throws Exception {
        AtomicInteger requestedBytes = new AtomicInteger();
        enableAsync(stream, successfulTransport(new AtomicInteger()),
                new BmcAsyncVectoredAdmissionController(1, 4, 1024));
        FileRange first = FileRange.createFileRange(0, 2);
        FileRange second = FileRange.createFileRange(100, 2);
        stream.readVectored(Arrays.asList(first, second), size -> {
            requestedBytes.addAndGet(size);
            return ByteBuffer.allocateDirect(size);
        });
        assertTrue(first.getData().get(5, TimeUnit.SECONDS).isDirect());
        assertTrue(second.getData().get(5, TimeUnit.SECONDS).isDirect());
        assertEquals(4, requestedBytes.get());
        assertEquals(98, stream.getVectoredBytesDiscarded());
    }

    @Test
    public void testAsyncReusesResponseEtagDetectionWhenHeadVersionIsMissing() throws Exception {
        for (boolean enabled : new boolean[] {true, false}) {
            stream.close();
            stream = createStream(executor, VectoredReadContext.builder()
                    .minSeekForVectorReads(0).changeDetectionEnabled(enabled).build());
            ControlledTransport transport = new ControlledTransport();
            enableAsync(stream, transport, new BmcAsyncVectoredAdmissionController(4, 4, 1024));
            FileRange first = FileRange.createFileRange(0, 2);
            FileRange second = FileRange.createFileRange(8, 2);
            stream.readVectored(Arrays.asList(first, second), ByteBuffer::allocate);
            ControlledGet a = transport.take();
            ControlledGet b = transport.take();
            a.target.responseETag("version-one");
            a.succeed();
            FileRange firstResponse = a.request.getRange().getStartByte() == 0 ? first : second;
            FileRange secondResponse = firstResponse == first ? second : first;
            firstResponse.getData().get(5, TimeUnit.SECONDS);
            if (enabled) {
                try {
                    b.target.responseETag("version-two");
                    fail("Expected existing response ETag check to reject the new version");
                } catch (IOException expected) {
                    assertTrue(expected.getMessage().contains("ETag changed"));
                }
                assertFutureFailsWith(secondResponse, "ETag changed");
                assertEquals(1, stream.getChangeDetectionViolations());
                assertTrue(b.completion.isCancelled());
            } else {
                b.target.responseETag("version-two");
                b.succeed();
                secondResponse.getData().get(5, TimeUnit.SECONDS);
                assertEquals(0, stream.getChangeDetectionViolations());
            }
        }
    }

    @After
    public void tearDown() throws Exception {
        if (stream != null) {
            stream.close();
        }
        if (asyncScheduler != null) asyncScheduler.shutdownNow();
        if (executor != null) {
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
