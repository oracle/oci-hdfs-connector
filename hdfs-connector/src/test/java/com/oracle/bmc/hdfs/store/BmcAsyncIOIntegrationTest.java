/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.auth.RefreshableOnNotAuthenticatedProvider;
import com.oracle.bmc.hdfs.BmcConstants;
import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.OCIMetricKeys;
import com.oracle.bmc.hdfs.monitoring.OCIMetricWithValue;
import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.http.signing.RequestSigner;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Test;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

/** Exercises the port's production wiring through Hadoop's existing vectored API. */
public class BmcAsyncIOIntegrationTest {
    @Test
    public void unconfiguredDirectStreamUsesHadoopFallbackAndPreservesPosition() throws Exception {
        ObjectStorage storage = mock(ObjectStorage.class);
        when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(invocation ->
                GetObjectResponse.builder().inputStream(new ByteArrayInputStream(new byte[] {2, 3}))
                        .contentRange(new com.oracle.bmc.model.Range(2L, 3L))
                        .contentLength(2L).build());
        Path path = new Path("/fallback-test");
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        try (BmcDirectFSInputStream stream = new BmcDirectFSInputStream(
                storage, new FileStatus(16, false, 1, 0, 0, path),
                () -> GetObjectRequest.builder().objectName("fallback-test"), 0, statistics,
                new com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector("READ", 30, 0))) {
            for (boolean explicitRelease : new boolean[] {false, true}) {
                FileRange range = FileRange.createFileRange(2, 2);
                if (explicitRelease) {
                    stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                            ignored -> { });
                } else {
                    stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
                }
                ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                assertEquals(2, result.get());
                assertEquals(3, result.get());
                assertEquals(0L, stream.getPos());
            }
        }
    }

    @Test
    public void hadoopRangesBeyondEofFailBeforeAllocationOrGet() throws Exception {
        ObjectStorage storage = mock(ObjectStorage.class);
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(enabled(), storage, transport, statistics);
        java.util.concurrent.atomic.AtomicInteger allocations =
                new java.util.concurrent.atomic.AtomicInteger();
        try (FSDataInputStream stream = new FSDataInputStream(open(store, statistics))) {
            for (FileRange range : new FileRange[] {
                    FileRange.createFileRange(17, 1), FileRange.createFileRange(15, 2)}) {
                assertThrows(java.io.EOFException.class,
                        () -> stream.readVectored(Collections.singletonList(range), size -> {
                            allocations.incrementAndGet();
                            return ByteBuffer.allocate(size);
                        }));
                // Suraj's stream attaches futures before synchronous validation.
                assertTrue(range.getData().isCompletedExceptionally());
            }
            assertEquals(0, allocations.get());
            assertEquals(0L, statistics.getBytesRead());
            verify(transport, never()).read(any(), any(), anyInt(), any());
            verify(storage, never()).getObject(any(GetObjectRequest.class));
        } finally {
            store.close();
        }
    }

    @Test
    public void hadoopVectoredReadUsesAsyncTransportAndPreservesStatistics() throws Exception {
        ObjectStorage storage = mock(ObjectStorage.class);
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        when(transport.read(any(), any(), anyInt(), any())).thenAnswer(invocation -> {
            VectoredReadTarget target = (VectoredReadTarget) invocation.getArguments()[1];
            target.requestDispatched();
            target.write(ByteBuffer.wrap(new byte[] {2, 3}));
            return CompletableFuture.completedFuture(null);
        });
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(enabled(), storage, transport, statistics);
        try (FSDataInputStream stream = new FSDataInputStream(open(store, statistics))) {
            FileRange range = FileRange.createFileRange(2, 2);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertEquals(2, result.get());
            assertEquals(3, result.get());
            assertEquals(0, stream.getPos());
            assertEquals(2L, statistics.getBytesRead());
            VectoredReadStatistics counters = (VectoredReadStatistics) stream.getWrappedStream();
            assertEquals(1L, counters.getVectoredReadOperations());
            assertEquals(1L, counters.getVectoredGetRequests());
            assertEquals(2L, counters.getVectoredBytesRead());
            verify(storage, never()).getObject(any(GetObjectRequest.class));
        } finally {
            store.close();
        }
        verify(transport).close();
    }

    @Test
    public void unavailableAsyncTransportKeepsExistingHadoopReads() throws Exception {
        ObjectStorage storage = mock(ObjectStorage.class);
        when(storage.getObject(any(GetObjectRequest.class))).thenReturn(
                GetObjectResponse.builder().inputStream(new ByteArrayInputStream(new byte[] {2, 3}))
                        .contentLength(2L).build());
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(enabled(), storage, null, statistics);
        try (FSInputStream stream = open(store, statistics)) {
            FileRange range = FileRange.createFileRange(2, 2);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            assertEquals(2, range.getData().get(5, TimeUnit.SECONDS).remaining());
            verify(storage).getObject(any(GetObjectRequest.class));
        } finally {
            store.close();
        }
    }

    @Test
    public void unbufferCancelsAsyncHadoopReadAndReleasesItsBuffer() throws Exception {
        ObjectStorage storage = mock(ObjectStorage.class);
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        CompletableFuture<Void> pending = new CompletableFuture<>();
        when(transport.read(any(), any(), anyInt(), any())).thenAnswer(invocation -> {
            ((VectoredReadTarget) invocation.getArguments()[1]).requestDispatched();
            return pending;
        });
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(enabled(), storage, transport, statistics);
        java.util.concurrent.atomic.AtomicInteger releases = new java.util.concurrent.atomic.AtomicInteger();
        try (FSInputStream stream = open(store, statistics)) {
            FileRange range = FileRange.createFileRange(2, 2);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate,
                    ignored -> releases.incrementAndGet());
            org.mockito.Mockito.verify(transport, org.mockito.Mockito.timeout(5000))
                    .read(any(), any(), anyInt(), any());
            ((org.apache.hadoop.fs.CanUnbuffer) stream).unbuffer();
            assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> range.getData().get(5, TimeUnit.SECONDS));
            assertTrue(pending.isCancelled());
            assertEquals(1, releases.get());
        } finally {
            store.close();
        }
    }

    @Test
    public void defaultConfigurationKeepsLegacyApiAndPropertyValues() throws Exception {
        Configuration conf = new Configuration(false);
        assertFalse((Boolean) BmcProperties.VECTORED_READ_ASYNC_ENABLED.getDefaultValue());
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(conf, mock(ObjectStorage.class), null, statistics);
        try (FSInputStream stream = open(store, statistics)) {
            assertTrue(((org.apache.hadoop.fs.StreamCapabilities) stream)
                    .hasCapability(org.apache.hadoop.fs.StreamCapabilities.VECTOREDIO));
            assertEquals(128 * 1024, stream.minSeekForVectorReads());
            assertEquals(2 * 1024 * 1024, stream.maxReadSizeForVectorReads());
        } finally {
            store.close();
        }
    }

    @Test
    public void rollbackDisablesAsyncInitializationAndKeepsSynchronousFallback() throws Exception {
        Configuration conf = enabled();
        conf.setBoolean(BmcConstants.VECTORED_READ_ENABLED_KEY, false);
        conf.set(BmcConstants.HOST_NAME_KEY, "https://localhost");
        BmcDataStoreFactory factory = spy(new BmcDataStoreFactory(conf));
        doThrow(new AssertionError("Rollback must not initialize async authentication"))
                .when(factory).createAuthenticator(any(BmcPropertyAccessor.class));
        assertNull(factory.createAsyncRangeGetTransport(new BmcPropertyAccessor(conf, "")));
        verify(factory, never()).createAuthenticator(any(BmcPropertyAccessor.class));

        ObjectStorage storage = mock(ObjectStorage.class);
        byte[] data = new byte[16];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) i;
        }
        when(storage.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            int start = request.getRange() == null ? 0 : request.getRange().getStartByte().intValue();
            return GetObjectResponse.builder()
                    .inputStream(new ByteArrayInputStream(data, start, data.length - start))
                    .contentRange(new com.oracle.bmc.model.Range((long) start, 15L))
                    .contentLength((long) data.length - start).build();
        });
        AsyncRangeGetTransport transport = mock(AsyncRangeGetTransport.class);
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = store(conf, storage, transport, statistics);
        try (FSInputStream stream = open(store, statistics)) {
            assertFalse(((org.apache.hadoop.fs.StreamCapabilities) stream)
                    .hasCapability(org.apache.hadoop.fs.StreamCapabilities.VECTOREDIO));
            FileRange range = FileRange.createFileRange(2, 2);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            assertTrue("Rollback reads must complete synchronously", range.getData().isDone());
            ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
            assertEquals(2, result.get());
            assertEquals(3, result.get());
            assertEquals(0L, stream.getPos());
            assertEquals(0L, ((VectoredReadStatistics) stream).getVectoredGetRequests());
            // Hadoop's synchronous fallback seeks to the range, then reopens at the saved position.
            org.mockito.ArgumentCaptor<GetObjectRequest> requests =
                    org.mockito.ArgumentCaptor.forClass(GetObjectRequest.class);
            verify(storage, times(2)).getObject(requests.capture());
            assertEquals(Long.valueOf(2L), requests.getAllValues().get(0).getRange().getStartByte());
            assertNull(requests.getAllValues().get(1).getRange());
            verify(transport, never()).read(any(), any(), anyInt(), any());
        } finally {
            store.close();
        }
    }

    @Test
    public void factoryFallsBackForUnsupportedTransportSettings() throws Exception {
        for (String key : new String[] {
                BmcConstants.READ_AHEAD_KEY, BmcConstants.IN_MEMORY_READ_BUFFER_KEY,
                BmcConstants.READ_STREAM_CLASS_KEY, BmcConstants.OBJECT_STORE_CLIENT_CLASS_KEY,
                BmcConstants.HTTP_PROXY_URI_KEY, BmcConstants.OCI_DELEGATION_TOKEN_FILEPATH_KEY}) {
            Configuration conf = enabled();
            conf.set(key, "true");
            assertNull(new BmcDataStoreFactory(conf)
                    .createAsyncRangeGetTransport(new BmcPropertyAccessor(conf, "")));
        }
        Configuration conf = new Configuration(false);
        assertNull(new BmcDataStoreFactory(conf)
                .createAsyncRangeGetTransport(new BmcPropertyAccessor(conf, "")));
    }

    @Test
    public void countsCredentialRefreshGetInStreamAndBatchMetrics() throws Exception {
        assertDispatchedGetCounts(true, false);
    }

    @Test
    public void doesNotCountSigningFailureAsDispatchedGet() throws Exception {
        assertDispatchedGetCounts(false, true);
    }

    @Test
    public void countsSuccessfulAsyncGetOnce() throws Exception {
        assertDispatchedGetCounts(false, false);
    }

    private static void assertDispatchedGetCounts(boolean refreshCredentials, boolean failSigning)
            throws Exception {
        AtomicInteger serverGets = new AtomicInteger();
        AtomicInteger refreshes = new AtomicInteger();
        AtomicReference<String> credential = new AtomicReference<>(refreshCredentials ? "stale" : "fresh");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            serverGets.incrementAndGet();
            if ("stale".equals(exchange.getRequestHeaders().getFirst("authorization"))) {
                exchange.sendResponseHeaders(401, -1L);
                exchange.close();
                return;
            }
            exchange.getResponseHeaders().set("ETag", "fixed-version");
            exchange.getResponseHeaders().set("Content-Range", "bytes 0-0/16");
            exchange.sendResponseHeaders(206, 1);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(7);
            }
        });
        server.start();
        RequestSigner signer = (uri, method, headers, body) -> {
            if (failSigning) {
                throw new IllegalStateException("synthetic signing failure before dispatch");
            }
            return Collections.singletonMap("authorization", credential.get());
        };
        RefreshableOnNotAuthenticatedProvider<String> provider = refreshCredentials ? () -> {
            refreshes.incrementAndGet();
            credential.set("fresh");
            return credential.get();
        } : null;
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer, provider, 1, 1, 4, 5_000, 5_000);
        OCIMonitorPluginHandler monitor = mock(OCIMonitorPluginHandler.class);
        when(monitor.isEnabled()).thenReturn(true);
        AtomicLong batchWireAttempts = new AtomicLong(-1);
        CountDownLatch batchRecorded = new CountDownLatch(1);
        doAnswer(invocation -> {
            batchWireAttempts.set((Long) invocation.getArguments()[1]);
            batchRecorded.countDown();
            return null;
        }).when(monitor).recordValue(eq(OCIMetricKeys.VECTORED_WIRE_ATTEMPT_COUNT),
                anyLong(), eq(OCIMetricWithValue.Aggregation.SUM));
        ObjectStorage storage = mock(ObjectStorage.class);
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        BmcDataStore store = new BmcDataStore(new BmcPropertyAccessor(enabled(), ""), storage,
                "namespace", "bucket", statistics, monitor, transport);
        try (FSInputStream stream = open(store, statistics)) {
            FileRange range = FileRange.createFileRange(0, 1);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
            if (failSigning) {
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> range.getData().get(5, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof IOException);
                assertTrue(failure.getCause().getCause() instanceof IllegalStateException);
                assertEquals("synthetic signing failure before dispatch",
                        failure.getCause().getCause().getMessage());
            } else {
                assertEquals(7, range.getData().get(5, TimeUnit.SECONDS).get());
            }
            assertTrue("Expected the completed batch's wire-attempt snapshot",
                    batchRecorded.await(5, TimeUnit.SECONDS));
            long expectedGets = failSigning ? 0 : refreshCredentials ? 2 : 1;
            assertEquals(expectedGets, serverGets.get());
            assertEquals(expectedGets, ((VectoredReadStatistics) stream).getVectoredGetRequests());
            assertEquals(expectedGets, batchWireAttempts.get());
            assertEquals(refreshCredentials ? 1 : 0, refreshes.get());
            assertEquals(failSigning ? 0 : 1, statistics.getBytesRead());
            verify(storage, never()).getObject(any(GetObjectRequest.class));
        } finally {
            store.close();
            server.stop(0);
        }
    }

    private static Configuration enabled() {
        Configuration conf = new Configuration(false);
        conf.setBoolean(BmcConstants.VECTORED_READ_ASYNC_ENABLED_KEY, true);
        conf.setInt(BmcConstants.VECTORED_READ_MIN_SEEK_SIZE_KEY, 0);
        return conf;
    }

    private static BmcDataStore store(Configuration conf, ObjectStorage storage,
            AsyncRangeGetTransport transport, FileSystem.Statistics statistics) {
        return new BmcDataStore(new BmcPropertyAccessor(conf, ""), storage,
                "namespace", "bucket", statistics, mock(OCIMonitorPluginHandler.class), transport);
    }

    private static FSInputStream open(BmcDataStore store, FileSystem.Statistics statistics)
            throws Exception {
        Path path = new Path("/async-test");
        return store.openReadStream(new FileStatus(16, false, 1, 0, 0, path), path, 0, statistics);
    }
}
