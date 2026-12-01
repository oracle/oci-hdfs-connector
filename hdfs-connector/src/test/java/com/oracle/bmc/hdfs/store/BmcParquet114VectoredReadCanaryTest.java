/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.hadoop.util.HadoopStreams;
import org.apache.parquet.hadoop.util.wrapped.io.VectorIoBridge;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.io.SeekableInputStream;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Parquet 1.14 API canary against the connector stream. The live OCI variant
 * is in TestBmcContractVectoredRead.
 */
public class BmcParquet114VectoredReadCanaryTest {
    private static final int FILE_LENGTH = 1024 * 1024;
    private static final byte[] DATA = createData();

    @Test
    public void parquetVectorIoBridgeUsesConnectorReadVectored() throws Exception {
        ObjectStorage objectStorage = mock(ObjectStorage.class);
        when(objectStorage.getObject(any(GetObjectRequest.class)))
                .thenAnswer(new RangeAnswer());
        RetryMetricsCollector retryMetrics = mock(RetryMetricsCollector.class);
        when(retryMetrics.getRetryConfiguration()).thenReturn(null);

        FileStatus status = new FileStatus(
                FILE_LENGTH, false, 1, 128 * 1024 * 1024,
                System.currentTimeMillis(), new Path("/canary/file.parquet"));
        Supplier<GetObjectRequest.Builder> requestBuilder = () -> GetObjectRequest.builder()
                .namespaceName("namespace")
                .bucketName("bucket")
                .objectName("canary/file.parquet");
        ExecutorService executor = Executors.newFixedThreadPool(4);
        BmcVectoredFSInputStream connector = new BmcVectoredFSInputStream(
                objectStorage, status, requestBuilder, 3,
                new FileSystem.Statistics("oci"), executor,
                VectoredReadContext.getDefault(), retryMetrics);

        List<ParquetFileRange> ranges = Arrays.asList(
                new ParquetFileRange(0, 4096),
                new ParquetFileRange(256 * 1024, 4096),
                new ParquetFileRange(512 * 1024, 4096));
        long callsBefore = VectorIoBridge.instance().getVectorReads();

        try (SeekableInputStream parquet =
                     HadoopStreams.wrap(new FSDataInputStream(connector))) {
            HeapByteBufferAllocator allocator = HeapByteBufferAllocator.getInstance();
            assertTrue(parquet.readVectoredAvailable(allocator));
            parquet.readVectored(ranges, allocator);

            for (ParquetFileRange range : ranges) {
                ByteBuffer buffer = range.getDataReadFuture().get(5, TimeUnit.SECONDS);
                byte[] actual = new byte[buffer.remaining()];
                buffer.get(actual);
                assertArrayEquals(
                        Arrays.copyOfRange(DATA, (int) range.getOffset(),
                                (int) range.getOffset() + range.getLength()),
                        actual);
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(callsBefore + 1, VectorIoBridge.instance().getVectorReads());
        assertEquals(1, connector.getVectoredReadOperations());
        assertEquals(3, connector.getVectoredRangesRequested());
    }

    private static byte[] createData() {
        byte[] data = new byte[FILE_LENGTH];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i & 0xff);
        }
        return data;
    }

    private static final class RangeAnswer implements Answer<GetObjectResponse> {
        @Override
        public GetObjectResponse answer(InvocationOnMock invocation) {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            Range range = request.getRange();
            int start = range.getStartByte().intValue();
            int end = range.getEndByte().intValue() + 1;
            return GetObjectResponse.builder()
                    .contentLength((long) (end - start))
                    .contentRange(range)
                    .eTag("canary-etag")
                    .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(DATA, start, end)))
                    .build();
        }
    }
}
