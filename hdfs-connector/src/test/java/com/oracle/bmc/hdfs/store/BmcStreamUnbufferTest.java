/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.impl.StoreImplementationUtils;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class BmcStreamUnbufferTest {
    private static final byte[] DATA = {10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21};

    @Test
    public void customBaseSubclassMustOptIntoUnbufferSupport() throws Exception {
        try (BmcFSInputStream custom = new BmcFSInputStream(mock(ObjectStorage.class),
                new FileStatus(), GetObjectRequest::builder, 0,
                new FileSystem.Statistics("oci"), mock(RetryMetricsCollector.class)) {
            @Override
            protected long doSeek(long position) {
                return position;
            }
        }) {
            assertFalse(custom instanceof CanUnbuffer);
            assertFalse(custom instanceof StreamCapabilities);
            assertFalse(StoreImplementationUtils.hasCapability(custom, StreamCapabilities.UNBUFFER));
        }
    }

    @Test
    public void allBuiltInModesReleaseResourcesAndResumeAtSavedPosition() throws Exception {
        for (Mode mode : Mode.values()) {
            try (Fixture fixture = new Fixture(mode)) {
                BmcFSInputStream stream = fixture.stream;
                assertTrue(mode.name(), stream.hasCapability(StreamCapabilities.UNBUFFER));
                stream.unbuffer(); // unused streams must stay lazy
                assertEquals(0, fixture.requests.size());
                assertEquals(DATA[0], stream.read());
                fixture.drain();
                int initialRequests = fixture.requests.size();
                assertEquals(1, stream.getPos());

                stream.unbuffer();
                stream.unbuffer();
                fixture.assertAllBodiesClosed();
                assertEquals(1, stream.getPos());
                assertEquals(DATA[1], stream.read());
                fixture.drain();
                assertTrue(mode + " must rebuild discarded read state",
                        fixture.requests.size() > initialRequests);
                assertEquals(2, stream.getPos());

                // Especially important for in-memory buffers rebuilt after unbuffer: the cached
                // bytes must still use absolute file offsets, including backward seeks.
                stream.seek(0);
                assertEquals(DATA[0], stream.read());
                stream.close();
                stream.unbuffer();
                fixture.drain();
                fixture.assertAllBodiesClosed();
                try {
                    stream.read();
                    fail("unbuffer must not reopen a closed " + mode + " stream");
                } catch (IOException expected) {
                    // expected
                }
            }
        }
    }

    @Test
    public void readAfterUnbufferAtEofDoesNotFetchAgainAndCanSeekBackwards() throws Exception {
        for (Mode mode : new Mode[] {Mode.DIRECT, Mode.IN_MEMORY}) {
            try (Fixture fixture = new Fixture(mode)) {
                byte[] result = new byte[DATA.length];
                assertEquals(DATA.length, fixture.stream.read(result, 0, result.length));
                assertArrayEquals(DATA, result);
                for (int i = 0; i < 3; i++) {
                    fixture.stream.unbuffer();
                    assertEquals(0, fixture.stream.available());
                    assertEquals(-1, fixture.stream.read());
                    assertEquals(-1, fixture.stream.read(new byte[1], 0, 1));
                    assertEquals(DATA.length, fixture.stream.getPos());
                    assertEquals(mode.name(), 1, fixture.requests.size());
                }
                fixture.stream.seek(0);
                assertEquals(DATA[0], fixture.stream.read());
                assertEquals(mode.name(), 2, fixture.requests.size());
            }
        }
    }

    @Test
    public void emptyInMemoryObjectRemainsAtEofWithoutFetchingPayload() throws Exception {
        ObjectStorage client = mock(ObjectStorage.class);
        FileStatus empty = new FileStatus(0, false, 1, 4096, 0, new Path("/empty"));
        try (BmcInMemoryFSInputStream stream = new BmcInMemoryFSInputStream(client, empty,
                GetObjectRequest::builder, 0, new FileSystem.Statistics("oci"),
                mock(RetryMetricsCollector.class))) {
            for (int i = 0; i < 3; i++) {
                assertEquals(0, stream.available());
                assertEquals(-1, stream.read());
                assertEquals(-1, stream.read(new byte[1], 0, 1));
                assertEquals(0, stream.getPos());
                stream.seek(0);
                stream.unbuffer();
            }
        }
        verifyZeroInteractions(client);
    }

    @Test
    public void unbufferClearsOwnedFooterCacheButPreservesSharedCache() throws Exception {
        ObjectStorage client = mock(ObjectStorage.class);
        when(client.getObject(any(GetObjectRequest.class))).thenAnswer(call ->
                GetObjectResponse.builder().inputStream(new ByteArrayInputStream(new byte[8])).build());
        FileStatus status = new FileStatus(12, false, 1, 4096, 0, new Path("/file"));
        Supplier<GetObjectRequest.Builder> builder = () -> GetObjectRequest.builder().objectName("object");
        FileSystem.Statistics stats = new FileSystem.Statistics("oci");
        RetryMetricsCollector retries = mock(RetryMetricsCollector.class);
        try (BmcReadAheadFSInputStream owned = new BmcReadAheadFSInputStream(client, status,
                builder, 0, stats, 8, "maximumSize=10", retries, false, true)) {
            owned.seek(4);
            assertEquals(0, owned.read());
            verify(client, times(2)).getObject(any(GetObjectRequest.class));
            owned.unbuffer();
            owned.seek(4);
            assertEquals(0, owned.read());
            verify(client, times(4)).getObject(any(GetObjectRequest.class));
        }

        Cache<String, BmcReadAheadFSInputStream.ParquetFooterInfo> shared =
                CacheBuilder.newBuilder().build();
        BmcReadAheadFSInputStream.ParquetFooterInfo footer =
                new BmcReadAheadFSInputStream.ParquetFooterInfo();
        footer.footer = new byte[8];
        shared.put("object", footer);
        try (BmcReadAheadFSInputStream borrowed = new BmcReadAheadFSInputStream(client, status,
                builder, 0, stats, 8, shared, retries, false, true)) {
            borrowed.seek(4);
            assertEquals(0, borrowed.read());
            borrowed.unbuffer();
            assertSame(footer, shared.getIfPresent("object"));
        }
        assertSame(footer, shared.getIfPresent("object"));
    }

    private enum Mode { DIRECT, IN_MEMORY, READ_AHEAD, PARALLEL_READ_AHEAD }

    private static final class Fixture implements AutoCloseable {
        private final ExecutorService executor = Executors.newSingleThreadExecutor();
        private final List<GetObjectRequest> requests = new CopyOnWriteArrayList<>();
        private final List<TrackedBody> bodies = new CopyOnWriteArrayList<>();
        private final BmcFSInputStream stream;

        private Fixture(Mode mode) {
            ObjectStorage client = mock(ObjectStorage.class);
            when(client.getObject(any(GetObjectRequest.class))).thenAnswer(call -> {
                GetObjectRequest request = (GetObjectRequest) call.getArguments()[0];
                requests.add(request);
                Range range = request.getRange();
                int start = range == null ? 0 : range.getStartByte().intValue();
                int end = range == null || range.getEndByte() == null ? DATA.length
                        : Math.min(DATA.length, range.getEndByte().intValue() + 1);
                assertTrue("Range starts at or beyond EOF: " + start, start < DATA.length);
                TrackedBody body = new TrackedBody(Arrays.copyOfRange(DATA, start, end));
                bodies.add(body);
                return GetObjectResponse.builder().inputStream(body).contentLength((long) end - start)
                        .contentRange(new Range((long) start, (long) end - 1)).eTag("v1").build();
            });
            FileStatus status = new FileStatus(DATA.length, false, 1, 4096, 0, new Path("/file"));
            Supplier<GetObjectRequest.Builder> builder = () -> GetObjectRequest.builder()
                    .namespaceName("namespace").bucketName("bucket").objectName("object");
            FileSystem.Statistics stats = new FileSystem.Statistics("oci");
            RetryMetricsCollector retries = mock(RetryMetricsCollector.class);
            switch (mode) {
            case DIRECT:
                stream = new BmcDirectFSInputStream(client, status, builder, 0, stats, retries);
                break;
            case IN_MEMORY:
                stream = new BmcInMemoryFSInputStream(client, status, builder, 0, stats, retries);
                break;
            case READ_AHEAD:
                stream = new BmcReadAheadFSInputStream(client, status, builder, 0, stats,
                        4, "maximumSize=0", retries, false, false);
                break;
            case PARALLEL_READ_AHEAD:
                stream = new BmcParallelReadAheadFSInputStream(client, status, builder, 0, stats,
                        executor, 4, 2, retries, false);
                break;
            default:
                throw new AssertionError(mode);
            }
        }

        private void drain() throws Exception {
            executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        }

        private void assertAllBodiesClosed() {
            for (TrackedBody body : bodies) {
                assertTrue("Response body retained after resource release", body.closed);
            }
        }

        @Override
        public void close() throws Exception {
            try {
                stream.close();
                drain();
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private static final class TrackedBody extends ByteArrayInputStream {
        private volatile boolean closed;
        private TrackedBody(byte[] bytes) {
            super(bytes);
        }
        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
