/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Collection;
import java.util.function.Supplier;

import static com.oracle.bmc.hdfs.BmcConstants.*;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

/** Argument validation for the built-in streams that inherit the base read implementation. */
@RunWith(Parameterized.class)
public class BmcFSInputStreamTest {
    @Parameterized.Parameters(name = "inMemory={0}")
    public static Collection<Object[]> modes() {
        return Arrays.asList(new Object[][] {{false}, {true}});
    }

    private final boolean inMemory;
    private ObjectStorage objectStorage;
    private FileSystem.Statistics statistics;
    private BmcFSInputStream stream;

    public BmcFSInputStreamTest(boolean inMemory) {
        this.inMemory = inMemory;
    }

    @Before
    public void setUp() {
        objectStorage = mock(ObjectStorage.class);
        statistics = new FileSystem.Statistics("oci");
        Configuration conf = new Configuration(false);
        conf.setBoolean(READ_RETRY_BACKOFF_ENABLED_KEY, true);
        // Keep a regression fast even if invalid arguments accidentally enter the retry loop.
        conf.setLong(READ_RETRY_DELAY_MILLIS_KEY, 1);
        conf.setLong(READ_RETRY_MAX_DELAY_MILLIS_KEY, 4);
        conf.setLong(READ_RETRY_JITTER_MILLIS_KEY, 0);
        BmcPropertyAccessor properties = new BmcPropertyAccessor(conf, ".bucket.namespace");
        FileStatus status = new FileStatus(3, false, 1, 8, 0, new Path("oci://bucket@namespace/test"));
        Supplier<GetObjectRequest.Builder> request = () -> GetObjectRequest.builder()
                .namespaceName("namespace").bucketName("bucket").objectName("test");
        RetryMetricsCollector collector = new RetryMetricsCollector("READ", properties);
        BmcFSInputStream source = inMemory
                ? new BmcInMemoryFSInputStream(objectStorage, status, request, 2, statistics, collector)
                : new BmcDirectFSInputStream(objectStorage, status, request, 2, statistics, collector);
        stream = spy(source.configureReadRetries(properties));
    }

    @After
    public void tearDown() throws IOException {
        stream.close();
    }

    private void assertInvalidRead(Class<? extends Throwable> expected, byte[] buffer, int offset, int length)
            throws IOException {
        assertThrows(expected, () -> stream.read(buffer, offset, length));
        // No retries, remote stream initialization, position change, or byte accounting.
        verify(stream, never()).retryPolicy();
        verifyZeroInteractions(objectStorage);
        assertEquals(0, stream.getPos());
        assertEquals(0, statistics.getBytesRead());
    }

    @Test
    public void rejectsNullBuffer() throws IOException {
        assertInvalidRead(NullPointerException.class, null, 0, 10);
    }

    @Test
    public void rejectsNegativeOffset() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], -1, 10);
    }

    @Test
    public void rejectsNegativeLength() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 0, -1);
    }

    @Test
    public void rejectsLengthGreaterThanBuffer() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 0, 11);
    }

    @Test
    public void rejectsOffsetGreaterThanBuffer() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 11, 1);
    }

    @Test
    public void rejectsRangePastBufferEnd() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 5, 6);
    }

    @Test
    public void rejectsOverflowingLength() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 1, Integer.MAX_VALUE);
    }

    @Test
    public void rejectsOverflowingOffset() throws IOException {
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], Integer.MAX_VALUE, 1);
    }

    @Test
    public void validatesArgumentsEvenForZeroLengthReads() throws IOException {
        assertInvalidRead(NullPointerException.class, null, 0, 0);
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], -1, 0);
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 11, 0);
    }

    @Test
    public void validZeroLengthReadsRemainNoOps() throws IOException {
        assertEquals(0, stream.read(new byte[10], 0, 0));
        assertEquals(0, stream.read(new byte[10], 10, 0));
        assertEquals(0, stream.read(new byte[0], 0, 0));
        verify(stream, never()).retryPolicy();
        verifyZeroInteractions(objectStorage);
        assertEquals(0, stream.getPos());
        assertEquals(0, statistics.getBytesRead());
    }

    @Test
    public void invalidReadsLeaveAnInitializedStreamUsable() throws IOException {
        InputStream input = mock(InputStream.class);
        stream.setSourceInputStream(input);
        assertInvalidRead(NullPointerException.class, null, 0, 10);
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], -1, 10);
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 0, -1);
        assertInvalidRead(IndexOutOfBoundsException.class, new byte[10], 0, 11);
        verifyZeroInteractions(input);
        assertSame(input, stream.getSourceInputStream());

        byte[] buffer = new byte[1];
        when(input.read(buffer, 0, 1)).thenReturn(1);
        assertEquals(1, stream.read(buffer, 0, 1));
        assertEquals(1, stream.getPos());
        assertEquals(1, statistics.getBytesRead());
        verify(input, never()).close();
        verifyZeroInteractions(objectStorage);
    }

    @Test
    public void validReadsPreserveDataPositionStatisticsAndEof() throws IOException {
        when(objectStorage.getObject(any(GetObjectRequest.class))).thenReturn(GetObjectResponse.builder()
                .inputStream(new ByteArrayInputStream(new byte[] {1, 2, 3})).build());
        byte[] buffer = new byte[5];
        assertEquals(3, stream.read(buffer, 1, 3));
        assertArrayEquals(new byte[] {0, 1, 2, 3, 0}, buffer);
        assertEquals(3, stream.getPos());
        assertEquals(3, statistics.getBytesRead());
        assertEquals(-1, stream.read(buffer, 0, 1));
        assertEquals(0, stream.read(buffer, buffer.length, 0));
        assertEquals(3, stream.getPos());
        assertEquals(3, statistics.getBytesRead());
        verify(objectStorage, times(1)).getObject(any(GetObjectRequest.class));
    }
}
