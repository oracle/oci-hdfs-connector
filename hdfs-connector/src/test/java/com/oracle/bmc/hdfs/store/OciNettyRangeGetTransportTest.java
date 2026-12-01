/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.oracle.bmc.auth.RefreshableOnNotAuthenticatedProvider;
import com.oracle.bmc.http.signing.RequestSigner;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.sun.net.httpserver.HttpServer;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.DefaultChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.Future;
import java.io.BufferedInputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.junit.Test;

/** Tests the HTTP request and direct Netty-buffer body transfer used by async vectored reads. */
public class OciNettyRangeGetTransportTest {
    @Test
    public void blockedSignerDoesNotBlockResponsesOnTheSameEventLoop() throws Exception {
        CountDownLatch firstReceived = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        CountDownLatch signing = new CountDownLatch(1);
        CountDownLatch releaseSigning = new CountDownLatch(1);
        AtomicReference<String> signingThread = new AtomicReference<>();
        ExecutorService serverExecutor = Executors.newFixedThreadPool(2);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            try {
                if (exchange.getRequestURI().getRawPath().endsWith("/first")) {
                    firstReceived.countDown();
                    assertTrue(releaseResponse.await(5, TimeUnit.SECONDS));
                }
                exchange.sendResponseHeaders(206, 1);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(7);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                blockingSigner(signing, releaseSigning, signingThread), 1, 2, 2, 5_000, 5_000);
        try {
            ByteBuffer firstBytes = ByteBuffer.allocate(1);
            CompletableFuture<Void> first = transport.read(request("first"), target(firstBytes), 1,
                    new VectoredRangeReadTimings());
            assertTrue(firstReceived.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> blocked = transport.read(request("blocked"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            assertTrue(signing.await(5, TimeUnit.SECONDS));
            releaseResponse.countDown();
            first.get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] {7}, firstBytes.array());
            assertFalse(blocked.isDone());
            assertTrue(signingThread.get().startsWith("oci-hdfs-vectored-signing-"));
            ByteBuffer thirdBytes = ByteBuffer.allocate(1);
            transport.read(request("third"), target(thirdBytes), 1, new VectoredRangeReadTimings())
                    .get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] {7}, thirdBytes.array());
            assertTrue(blocked.cancel(true));
        } finally {
            releaseResponse.countDown();
            releaseSigning.countDown();
            transport.close();
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }

    @Test
    public void blockedSignerDoesNotBlockAnotherReadsTimeout() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        CountDownLatch signing = new CountDownLatch(1);
        CountDownLatch releaseSigning = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.countDown();
            try {
                releaseResponse.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                blockingSigner(signing, releaseSigning, new AtomicReference<>()), 1, 2, 2, 5_000, 500);
        try {
            CompletableFuture<Void> timedOut = transport.read(request("timeout"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            assertTrue(received.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> blocked = transport.read(request("blocked"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            assertTrue(signing.await(5, TimeUnit.SECONDS));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> timedOut.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof java.io.IOException);
            assertTrue(failure.getCause().getMessage().contains("timed out"));
            assertFalse(blocked.isDone());
            assertTrue(blocked.cancel(true));
        } finally {
            releaseResponse.countDown();
            releaseSigning.countDown();
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void signingQueueIsBoundedAndCloseCompletesBlockedAndQueuedReads() throws Exception {
        CountDownLatch signing = new CountDownLatch(1);
        CountDownLatch releaseSigning = new CountDownLatch(1);
        CountDownLatch received = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.countDown();
            exchange.sendResponseHeaders(206, 1);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(1);
            }
        });
        server.start();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                blockingSigner(signing, releaseSigning, new AtomicReference<>()), 1, 1, 1, 5_000, 5_000);
        try {
            CompletableFuture<Void> blocked = transport.read(request("blocked"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            assertTrue(signing.await(5, TimeUnit.SECONDS));
            CompletableFuture<Void> queued = transport.read(request("queued"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            CompletableFuture<Void> rejected = transport.read(request("rejected"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> rejected.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof RejectedExecutionException);
            assertTrue(queued.cancel(true));
            CompletableFuture<Void> replacement = transport.read(request("replacement"),
                    target(ByteBuffer.allocate(1)), 1, new VectoredRangeReadTimings());
            assertFalse(replacement.isDone());
            transport.close();
            for (CompletableFuture<Void> pending : Arrays.asList(blocked, replacement)) {
                ExecutionException closed = assertThrows(ExecutionException.class,
                        () -> pending.get(2, TimeUnit.SECONDS));
                assertTrue(closed.getCause() instanceof java.io.IOException);
                assertTrue(closed.getCause().getMessage().contains("closed"));
            }
            assertTrue(queued.isCancelled());
            releaseSigning.countDown();
            assertFalse("Cancelled signing must not dispatch a late HTTP request",
                    received.await(200, TimeUnit.MILLISECONDS));
        } finally {
            releaseSigning.countDown();
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void signingFailureDoesNotPreventTheNextRead() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(206, 1);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(9);
            }
        });
        server.start();
        RequestSigner signer = (uri, method, headers, body) -> {
            if (uri.getRawPath().endsWith("/bad-signature")) {
                throw new IllegalStateException("signing failed");
            }
            return Collections.emptyMap();
        };
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(), signer, 1, 1, 1, 5_000, 5_000);
        try {
            CompletableFuture<Void> bad = transport.read(request("bad-signature"), target(ByteBuffer.allocate(1)),
                    1, new VectoredRangeReadTimings());
            ExecutionException failure = assertThrows(ExecutionException.class, () -> bad.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IllegalStateException);
            ByteBuffer bytes = ByteBuffer.allocate(1);
            transport.read(request("good-signature"), target(bytes), 1, new VectoredRangeReadTimings())
                    .get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] {9}, bytes.array());
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    private static RequestSigner blockingSigner(CountDownLatch entered, CountDownLatch release,
            AtomicReference<String> threadName) {
        return (uri, method, headers, body) -> {
            if (uri.getRawPath().endsWith("/blocked")) {
                threadName.set(Thread.currentThread().getName());
                entered.countDown();
                // Model a credential provider that does not respond to interruption.
                assertTrue(com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(
                        release, 10, TimeUnit.SECONDS));
            }
            return Collections.emptyMap();
        };
    }

    @Test
    public void streamsRangeBodyAndPreservesEncodedObjectPath() throws Exception {
        AtomicReference<String> requestedPath = new AtomicReference<>();
        AtomicReference<String> requestedRange = new AtomicReference<>();
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicReference<String> responseETag = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestedPath.set(exchange.getRequestURI().getRawPath());
            requestedRange.set(exchange.getRequestHeaders().getFirst("Range"));
            authorization.set(exchange.getRequestHeaders().getFirst("authorization"));
            exchange.getResponseHeaders().set("ETag", "response-version");
            byte[] response = "234".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(206, response.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) ->
                Collections.singletonMap("authorization", "unit-test-signature");
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                1,
                1,
                1,
                5_000,
                5_000);
        try {
            ByteBuffer target = ByteBuffer.allocate(3);
            VectoredRangeReadTimings timings = new VectoredRangeReadTimings();
            transport.read(
                            GetObjectRequest.builder()
                                    .namespaceName("ns")
                                    .bucketName("bucket")
                                    .objectName("folder/a b")
                                    .range(new Range(2L, 4L))
                                    .build(),
                            target(target, responseETag::set),
                            3,
                            timings)
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals("234".getBytes(StandardCharsets.UTF_8), target.array());
            assertEquals("/n/ns/b/bucket/o/folder/a%20b", requestedPath.get());
            assertEquals("bytes=2-4", requestedRange.get());
            assertEquals("unit-test-signature", authorization.get());
            assertEquals("response-version", responseETag.get());
            assertTrue(timings.requestSigningMeasured);
            assertTrue(timings.requestSigningNanos > 0L);
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void streamsRangeBodyDeliveredInMultipleHttpFrames() throws Exception {
        byte[] response = new byte[64 * 1024];
        Arrays.fill(response, (byte) 7);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(206, response.length);
            try (OutputStream output = exchange.getResponseBody()) {
                for (int offset = 0; offset < response.length; offset += 1024) {
                    output.write(response, offset, 1024);
                    output.flush();
                    try {
                        Thread.sleep(2L);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(), signer, 1, 1, 1, 5_000, 5_000);
        try {
            ByteBuffer target = ByteBuffer.allocate(response.length);
            transport.read(
                            GetObjectRequest.builder()
                                    .namespaceName("ns")
                                    .bucketName("bucket")
                                    .objectName("object")
                                    .range(new Range(0L, (long) response.length - 1L))
                                    .build(),
                            target(target),
                            response.length,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals(response, target.array());
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void reusedPooledChannelGetsFreshReadTimeoutForEachRequest() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        List<Integer> remotePorts = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            int requestNumber = requests.incrementAndGet();
            remotePorts.add(exchange.getRemoteAddress().getPort());
            try {
                if (requestNumber == 2) {
                    Thread.sleep(600L);
                }
                byte[] response = new byte[] {(byte) requestNumber};
                exchange.sendResponseHeaders(206, response.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                1,
                1,
                1,
                5_000,
                1_000);
        try {
            ByteBuffer firstTarget = ByteBuffer.allocate(1);
            transport.read(
                            request("idle-first"),
                            target(firstTarget),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            Thread.sleep(700L);

            ByteBuffer secondTarget = ByteBuffer.allocate(1);
            transport.read(
                            request("idle-second"),
                            target(secondTarget),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] {1}, firstTarget.array());
            assertArrayEquals(new byte[] {2}, secondTarget.array());
            assertEquals(2, requests.get());
            assertEquals(remotePorts.get(0), remotePorts.get(1));
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void httpFailureReleasesPoolSlotForNextRead() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            if (requests.incrementAndGet() == 1) {
                exchange.sendResponseHeaders(503, -1L);
                exchange.close();
                return;
            }
            byte[] response = new byte[] {7};
            exchange.sendResponseHeaders(206, response.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                1,
                1,
                1,
                5_000,
                5_000);
        try {
            try {
                transport.read(
                                request("failure"),
                                target(ByteBuffer.allocate(1)),
                                1,
                                new VectoredRangeReadTimings())
                        .get(5, TimeUnit.SECONDS);
                org.junit.Assert.fail("Expected the first request to fail with HTTP 503");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof OciNettyRangeGetTransport.RangeGetStatusException);
                assertEquals(
                        503,
                        ((OciNettyRangeGetTransport.RangeGetStatusException) expected.getCause())
                                .getStatusCode());
            }

            ByteBuffer recovered = ByteBuffer.allocate(1);
            transport.read(
                            request("recovered-after-failure"),
                            target(recovered),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] {7}, recovered.array());
            assertEquals(2, requests.get());
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void cancellationReleasesPoolSlotForNextRead() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        CountDownLatch cancelledRequestReceived = new CountDownLatch(1);
        CountDownLatch releaseCancelledResponse = new CountDownLatch(1);
        ExecutorService serverExecutor = Executors.newFixedThreadPool(2);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            try {
                if (exchange.getRequestURI().getRawPath().endsWith("/cancelled")) {
                    cancelledRequestReceived.countDown();
                    releaseCancelledResponse.await(5, TimeUnit.SECONDS);
                    return;
                }
                byte[] response = new byte[] {8};
                exchange.sendResponseHeaders(206, response.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                1,
                1,
                1,
                5_000,
                5_000);
        try {
            CompletableFuture<Void> cancelled = transport.read(
                    request("cancelled"),
                    target(ByteBuffer.allocate(1)),
                    1,
                    new VectoredRangeReadTimings());
            assertTrue(cancelledRequestReceived.await(5, TimeUnit.SECONDS));
            assertTrue(cancelled.cancel(true));

            ByteBuffer recovered = ByteBuffer.allocate(1);
            transport.read(
                            request("recovered-after-cancellation"),
                            target(recovered),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertTrue(cancelled.isCancelled());
            assertArrayEquals(new byte[] {8}, recovered.array());
            assertEquals(2, requests.get());
        } finally {
            releaseCancelledResponse.countDown();
            transport.close();
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }

    @Test
    public void readTimeoutReleasesPoolSlotForNextRead() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        CountDownLatch timedOutRequestReceived = new CountDownLatch(1);
        CountDownLatch releaseTimedOutResponse = new CountDownLatch(1);
        ExecutorService serverExecutor = Executors.newFixedThreadPool(2);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            try {
                if (exchange.getRequestURI().getRawPath().endsWith("/timeout")) {
                    timedOutRequestReceived.countDown();
                    releaseTimedOutResponse.await(5, TimeUnit.SECONDS);
                    return;
                }
                byte[] response = new byte[] {9};
                exchange.sendResponseHeaders(206, response.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                1,
                1,
                1,
                5_000,
                100);
        try {
            CompletableFuture<Void> timedOut = transport.read(
                    request("timeout"),
                    target(ByteBuffer.allocate(1)),
                    1,
                    new VectoredRangeReadTimings());
            assertTrue(timedOutRequestReceived.await(5, TimeUnit.SECONDS));
            try {
                timedOut.get(5, TimeUnit.SECONDS);
                org.junit.Assert.fail("Expected the first request to time out");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof java.io.IOException);
                assertTrue(expected.getCause().getMessage().contains("timed out"));
            }

            ByteBuffer recovered = ByteBuffer.allocate(1);
            transport.read(
                            request("recovered-after-timeout"),
                            target(recovered),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] {9}, recovered.array());
            assertEquals(2, requests.get());
        } finally {
            releaseTimedOutResponse.countDown();
            transport.close();
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }

    @Test
    public void refreshTargetDropsDestinationImmediatelyWhenReadCompletes() {
        for (int completionMode = 0; completionMode < 3; completionMode++) {
            CompletableFuture<Void> completion = new CompletableFuture<>();
            OciNettyRangeGetTransport.PendingTarget pending = new OciNettyRangeGetTransport.PendingTarget(
                    target(ByteBuffer.allocate(1)), completion);
            if (completionMode == 0) {
                completion.cancel(true);
            } else if (completionMode == 1) {
                completion.completeExceptionally(new java.io.IOException("transport closed"));
            } else {
                completion.complete(null);
            }
            assertNull("A completed read must not retain its destination while refresh is pending",
                    pending.take());
        }

        CompletableFuture<Void> alreadyCancelled = new CompletableFuture<>();
        alreadyCancelled.cancel(true);
        assertNull(new OciNettyRangeGetTransport.PendingTarget(
                target(ByteBuffer.allocate(1)), alreadyCancelled).take());

        VectoredReadTarget destination = target(ByteBuffer.allocate(1));
        OciNettyRangeGetTransport.PendingTarget active = new OciNettyRangeGetTransport.PendingTarget(
                destination, new CompletableFuture<>());
        assertSame(destination, active.take());
        assertNull("Claiming a destination must also clear the refresh holder", active.take());
    }

    @Test
    public void cancellingOneReadDoesNotCancelCredentialRefreshForAnotherRead() throws Exception {
        AtomicReference<String> credential = new AtomicReference<>("stale");
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger cancelledRequests = new AtomicInteger();
        AtomicInteger liveRequests = new AtomicInteger();
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch releaseRefresh = new CountDownLatch(1);
        CountDownLatch staleRequests = new CountDownLatch(2);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            if (exchange.getRequestURI().getRawPath().endsWith("/cancelled")) {
                cancelledRequests.incrementAndGet();
            } else {
                liveRequests.incrementAndGet();
            }
            if ("stale".equals(exchange.getRequestHeaders().getFirst("authorization"))) {
                exchange.sendResponseHeaders(401, -1L);
                exchange.close();
                staleRequests.countDown();
                return;
            }
            exchange.sendResponseHeaders(206, 1);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(7);
            }
        });
        server.start();
        RefreshableOnNotAuthenticatedProvider<String> provider = () -> {
            refreshes.incrementAndGet();
            refreshStarted.countDown();
            assertTrue(com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(
                    releaseRefresh, 10, TimeUnit.SECONDS));
            credential.set("fresh");
            return credential.get();
        };
        RequestSigner signer = (uri, method, headers, body) ->
                Collections.singletonMap("authorization", credential.get());
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer, provider, 1, 2, 4, 5_000, 5_000);
        try {
            ByteBuffer cancelledBytes = ByteBuffer.allocate(1);
            CompletableFuture<Void> cancelled = transport.read(request("cancelled"), target(cancelledBytes),
                    1, new VectoredRangeReadTimings());
            assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
            ByteBuffer liveBytes = ByteBuffer.allocate(3);
            liveBytes.position(1);
            liveBytes.limit(2);
            CompletableFuture<Void> live = transport.read(request("live"), target(liveBytes),
                    1, new VectoredRangeReadTimings());
            assertTrue(staleRequests.await(5, TimeUnit.SECONDS));
            assertTrue(cancelled.cancel(true));
            assertFalse(live.isDone());
            releaseRefresh.countDown();
            live.get(5, TimeUnit.SECONDS);

            assertEquals(1, refreshes.get());
            assertEquals(1, cancelledRequests.get());
            assertEquals(2, liveRequests.get());
            assertTrue(cancelled.isCancelled());
            assertEquals(0, cancelledBytes.position());
            assertArrayEquals(new byte[] {0, 7, 0}, liveBytes.array());
        } finally {
            releaseRefresh.countDown();
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void closeCompletesReadWhileCredentialRefreshIgnoresInterruption() throws Exception {
        CountDownLatch refreshStarted = new CountDownLatch(1);
        CountDownLatch releaseRefresh = new CountDownLatch(1);
        CountDownLatch refreshFinished = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(401, -1L);
            exchange.close();
        });
        server.start();
        RefreshableOnNotAuthenticatedProvider<String> provider = () -> {
            refreshStarted.countDown();
            assertTrue(com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(
                    releaseRefresh, 10, TimeUnit.SECONDS));
            refreshFinished.countDown();
            return "fresh";
        };
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                (uri, method, headers, body) -> Collections.emptyMap(), provider,
                1, 1, 1, 5_000, 5_000);
        try {
            ByteBuffer bytes = ByteBuffer.allocate(1);
            CompletableFuture<Void> pending = transport.read(request("close-refresh"), target(bytes),
                    1, new VectoredRangeReadTimings());
            assertTrue(refreshStarted.await(5, TimeUnit.SECONDS));
            transport.close();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> pending.get(2, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof java.io.IOException);
            assertTrue(failure.getCause().getMessage().contains("closed"));
            assertEquals("Closing reads must not wait for the provider to finish", 1L,
                    refreshFinished.getCount());
            releaseRefresh.countDown();
            assertTrue(refreshFinished.await(5, TimeUnit.SECONDS));
            assertEquals(1, requests.get());
            assertEquals(0, bytes.position());
        } finally {
            releaseRefresh.countDown();
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void refreshesCredentialsAndRetriesOnceAfterUnauthorized() throws Exception {
        AtomicReference<String> credential = new AtomicReference<>("stale-credential");
        AtomicReference<String> refreshThread = new AtomicReference<>();
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger requests = new AtomicInteger();
        List<String> authorizations = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            String authorization = exchange.getRequestHeaders().getFirst("authorization");
            authorizations.add(authorization);
            requests.incrementAndGet();
            if ("stale-credential".equals(authorization)) {
                exchange.sendResponseHeaders(401, -1L);
                exchange.close();
                return;
            }
            byte[] response = new byte[] {7};
            exchange.sendResponseHeaders(206, response.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) ->
                Collections.singletonMap("authorization", credential.get());
        RefreshableOnNotAuthenticatedProvider<String> provider = () -> {
            refreshThread.set(Thread.currentThread().getName());
            refreshes.incrementAndGet();
            credential.set("fresh-credential");
            return credential.get();
        };
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                provider,
                1,
                1,
                1,
                5_000,
                5_000);
        try {
            ByteBuffer target = ByteBuffer.allocate(1);
            transport.read(
                            request("refresh-success"),
                            target(target),
                            1,
                            new VectoredRangeReadTimings())
                    .get(5, TimeUnit.SECONDS);

            assertArrayEquals(new byte[] {7}, target.array());
            assertEquals(2, requests.get());
            assertEquals(1, refreshes.get());
            assertEquals(
                    Arrays.asList("stale-credential", "fresh-credential"), authorizations);
            assertTrue(refreshThread.get().startsWith("oci-hdfs-vectored-auth-refresh-"));
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void stopsAfterOneCredentialRefreshWhenUnauthorizedPersists() throws Exception {
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.sendResponseHeaders(401, -1L);
            exchange.close();
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) ->
                Collections.singletonMap("authorization", "rejected-credential");
        RefreshableOnNotAuthenticatedProvider<String> provider = () -> {
            refreshes.incrementAndGet();
            return "still-rejected";
        };
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                signer,
                provider,
                1,
                1,
                1,
                5_000,
                5_000);
        try {
            try {
                transport.read(
                                request("refresh-failure"),
                                target(ByteBuffer.allocate(1)),
                                1,
                                new VectoredRangeReadTimings())
                        .get(5, TimeUnit.SECONDS);
                org.junit.Assert.fail("Expected the retried range read to remain unauthorized");
            } catch (ExecutionException expected) {
                assertTrue(expected.getCause() instanceof OciNettyRangeGetTransport.RangeGetStatusException);
                assertEquals(
                        401,
                        ((OciNettyRangeGetTransport.RangeGetStatusException) expected.getCause())
                                .getStatusCode());
            }
            assertEquals(2, requests.get());
            assertEquals(1, refreshes.get());
        } finally {
            transport.close();
            server.stop(0);
        }
    }

    @Test
    public void failsRangeReadWhenPeerClosesBeforeSendingResponse() throws Exception {
        ServerSocket server = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"));
        Thread peer = new Thread(() -> {
            try (Socket socket = server.accept();
                    BufferedInputStream input = new BufferedInputStream(socket.getInputStream())) {
                int first = -1;
                int second = -1;
                int third = -1;
                int current;
                while ((current = input.read()) != -1) {
                    if (first == '\r' && second == '\n' && third == '\r' && current == '\n') {
                        return;
                    }
                    first = second;
                    second = third;
                    third = current;
                }
            } catch (Exception ignored) {
                // The test closes the server only after its request has completed.
            }
        });
        peer.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getLocalPort(), signer, 1, 1, 1, 5_000, 5_000);
        try {
            try {
                transport.read(
                                GetObjectRequest.builder()
                                        .namespaceName("ns")
                                        .bucketName("bucket")
                                        .objectName("object")
                                        .range(new Range(0L, 2L))
                                        .build(),
                                target(ByteBuffer.allocate(3)),
                                3,
                                new VectoredRangeReadTimings())
                        .get(5, TimeUnit.SECONDS);
                org.junit.Assert.fail("Expected the range read to fail when the peer closes its channel");
            } catch (ExecutionException expected) {
                org.junit.Assert.assertTrue(expected.getCause() instanceof java.io.IOException);
                org.junit.Assert.assertTrue(
                        expected.getCause().getMessage().contains("channel closed before the response completed"));
            }
        } finally {
            transport.close();
            server.close();
            peer.join(5_000);
        }
    }

    @Test
    public void dataStoreCloseFromRangeCompletionDoesNotBlockNettyEventLoop() throws Exception {
        CountDownLatch firstRequestReceived = new CountDownLatch(1);
        CountDownLatch secondRequestReceived = new CountDownLatch(1);
        CountDownLatch releaseFirstResponse = new CountDownLatch(1);
        CountDownLatch releaseSecondResponse = new CountDownLatch(1);
        ExecutorService serverExecutor = Executors.newFixedThreadPool(2);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            boolean first = exchange.getRequestURI().getRawPath().endsWith("/first");
            CountDownLatch received = first ? firstRequestReceived : secondRequestReceived;
            CountDownLatch release = first ? releaseFirstResponse : releaseSecondResponse;
            received.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release test response");
                }
                byte[] response = new byte[] {1};
                exchange.sendResponseHeaders(206, response.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();

        RequestSigner signer = (uri, method, headers, body) -> Collections.emptyMap();
        OciNettyRangeGetTransport transport = new OciNettyRangeGetTransport(
                "http://127.0.0.1:" + server.getAddress().getPort(), signer, 2, 2, 2, 5_000, 5_000);
        BmcDataStore dataStore = new BmcDataStore(
                new BmcPropertyAccessor(new Configuration(false), ""),
                mock(ObjectStorage.class),
                "namespace",
                "bucket",
                new FileSystem.Statistics("ocitest"),
                null,
                transport);
        try {
            CompletableFuture<Void> first = transport.read(
                    request("first"),
                    target(ByteBuffer.allocate(1)),
                    1,
                    new VectoredRangeReadTimings());
            assertTrue(firstRequestReceived.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> second = transport.read(
                    request("second"),
                    target(ByteBuffer.allocate(1)),
                    1,
                    new VectoredRangeReadTimings());
            assertTrue(secondRequestReceived.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> closeCallback = second.thenRun(dataStore::close);
            releaseSecondResponse.countDown();

            closeCallback.get(5, TimeUnit.SECONDS);
            releaseFirstResponse.countDown();
            first.handle((ignored, failure) -> null).get(5, TimeUnit.SECONDS);
        } finally {
            releaseFirstResponse.countDown();
            releaseSecondResponse.countDown();
            dataStore.close();
            server.stop(0);
            serverExecutor.shutdownNow();
        }
    }

    @Test
    public void cancelledQueuedAcquisitionDoesNotStartAConnectionOrOccupyQueueCapacity() {
        try (PoolFixture fixture = new PoolFixture(1, 1)) {
            Future<Channel> connecting = fixture.pool.acquire();
            Future<Channel> cancelled = fixture.pool.acquire();
            assertTrue(cancelled.cancel(false));
            Future<Channel> replacement = fixture.pool.acquire();
            assertFalse(replacement.isDone());
            assertEquals(1, fixture.connections.size());

            fixture.connections.get(0).setSuccess();
            Channel first = connecting.getNow();
            assertTrue(fixture.pool.release(first).isSuccess());
            assertSame(first, replacement.getNow());
            assertEquals("The cancelled waiter must never connect", 1, fixture.connections.size());
        }
    }

    @Test
    public void cancelledConnectClosesItsChannelAndImmediatelyAdmitsNextAcquisition() {
        try (PoolFixture fixture = new PoolFixture(1, 1)) {
            Future<Channel> connecting = fixture.pool.acquire();
            Future<Channel> queued = fixture.pool.acquire();
            assertTrue(connecting.cancel(false));
            assertTrue(fixture.connections.get(0).isCancelled());
            assertFalse(fixture.connections.get(0).channel().isOpen());
            assertEquals(2, fixture.connections.size());
            fixture.connections.get(1).setSuccess();
            assertSame(fixture.connections.get(1).channel(), queued.getNow());
        }
    }

    @Test
    public void lateConnectSuccessAfterCancellationDoesNotReleaseAnotherAcquisition() {
        try (PoolFixture fixture = new PoolFixture(1, 1)) {
            Future<Channel> cancelled = fixture.pool.acquire();
            DefaultChannelPromise firstConnect = fixture.connections.get(0);
            assertTrue(firstConnect.setUncancellable());
            Future<Channel> next = fixture.pool.acquire();
            assertTrue(cancelled.cancel(false));
            assertFalse(firstConnect.channel().isOpen());
            assertEquals(2, fixture.connections.size());

            firstConnect.setSuccess();
            fixture.connections.get(1).setSuccess();
            Channel live = next.getNow();
            assertTrue(live.isActive());
            Future<Channel> waiting = fixture.pool.acquire();
            assertFalse(waiting.isDone());
            assertTrue(fixture.pool.release(live).isSuccess());
            assertSame(live, waiting.getNow());
            assertEquals(2, fixture.connections.size());
        }
    }

    @Test
    public void connectionFailureAdmitsQueuedReadWithoutWaitingForAcquisitionTimeout() {
        try (PoolFixture fixture = new PoolFixture(1, 1)) {
            Future<Channel> failed = fixture.pool.acquire();
            Future<Channel> queued = fixture.pool.acquire();
            java.io.IOException failure = new java.io.IOException("connect failed");
            fixture.connections.get(0).setFailure(failure);
            assertSame(failure, failed.cause());
            assertFalse(fixture.connections.get(0).channel().isOpen());
            assertEquals(2, fixture.connections.size());
            fixture.connections.get(1).setSuccess();
            assertTrue(queued.isSuccess());
        }
    }

    @Test
    public void acquisitionTimeoutAndQueueOverflowPreserveCapacityForLaterReads() {
        try (PoolFixture fixture = new PoolFixture(1, 1)) {
            Future<Channel> active = fixture.pool.acquire();
            fixture.connections.get(0).setSuccess();
            Future<Channel> timedOut = fixture.pool.acquire();
            Future<Channel> rejected = fixture.pool.acquire();
            assertTrue(rejected.cause() instanceof AsyncQueueFullException);
            fixture.clock.advanceTimeBy(30_001L, TimeUnit.MILLISECONDS);
            fixture.clock.runScheduledPendingTasks();
            assertTrue(timedOut.cause() instanceof java.io.IOException);
            assertTrue(timedOut.cause().getMessage().contains("acquisition timed out"));

            Future<Channel> replacement = fixture.pool.acquire();
            assertFalse(replacement.isDone());
            assertTrue(fixture.pool.release(active.getNow()).isSuccess());
            assertSame(active.getNow(), replacement.getNow());
            assertEquals(1, fixture.connections.size());
        }
    }

    @Test
    public void channelReuseSkipsClosedIdleChannelsAndEnforcesConnectionLimit() {
        try (PoolFixture fixture = new PoolFixture(2, 1)) {
            Future<Channel> first = fixture.pool.acquire();
            Future<Channel> second = fixture.pool.acquire();
            Future<Channel> queued = fixture.pool.acquire();
            assertEquals(2, fixture.connections.size());
            assertFalse(queued.isDone());
            fixture.connections.get(0).setSuccess();
            fixture.connections.get(1).setSuccess();
            assertTrue(fixture.pool.release(first.getNow()).isSuccess());
            assertSame(first.getNow(), queued.getNow());
            assertTrue(fixture.pool.release(queued.getNow()).isSuccess());
            assertTrue(fixture.pool.release(second.getNow()).isSuccess());
            first.getNow().close();
            Future<Channel> reused = fixture.pool.acquire();
            assertSame(second.getNow(), reused.getNow());
            assertEquals(2, fixture.connections.size());
            Future<Channel> fresh = fixture.pool.acquire();
            assertEquals(3, fixture.connections.size());
            fixture.connections.get(2).setSuccess();
            assertSame(fixture.connections.get(2).channel(), fresh.getNow());
        }
    }

    @Test
    public void closingPoolFailsQueuedAndConnectingReadsAndClosesBorrowedChannels() {
        try (PoolFixture fixture = new PoolFixture(2, 1)) {
            Future<Channel> connecting = fixture.pool.acquire();
            Future<Channel> borrowed = fixture.pool.acquire();
            fixture.connections.get(1).setSuccess();
            Future<Channel> queued = fixture.pool.acquire();
            Future<Void> closed = fixture.pool.closeAsync();
            assertTrue(closed.isSuccess());
            assertSame(closed, fixture.pool.closeAsync());
            assertTrue(connecting.cause() instanceof java.io.IOException);
            assertTrue(queued.cause() instanceof java.io.IOException);
            assertTrue(fixture.connections.get(0).isCancelled());
            assertFalse(fixture.connections.get(0).channel().isOpen());
            assertFalse(borrowed.getNow().isOpen());
            assertTrue(fixture.pool.acquire().cause() instanceof java.io.IOException);
        }
    }

    @Test
    public void cancellationBeforeAcquisitionRunsDoesNotConnect() throws Exception {
        DefaultEventExecutor executor = new DefaultEventExecutor();
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch unblock = new CountDownLatch(1);
        AtomicInteger connects = new AtomicInteger();
        OciNettyRangeGetTransport.CancellableChannelPool pool =
                new OciNettyRangeGetTransport.CancellableChannelPool(new Bootstrap(), executor,
                        1, 1, 30_000L, ignored -> {
                            connects.incrementAndGet();
                            throw new AssertionError("Cancelled acquisition must not connect");
                        });
        try {
            executor.execute(() -> {
                blocked.countDown();
                com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly(unblock);
            });
            assertTrue(blocked.await(5, TimeUnit.SECONDS));
            Future<Channel> pending = pool.acquire();
            assertTrue(pending.cancel(false));
            unblock.countDown();
            executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertEquals(0, connects.get());
        } finally {
            unblock.countDown();
            pool.closeAsync().get(5, TimeUnit.SECONDS);
            executor.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS);
        }
    }

    private static final class PoolFixture implements AutoCloseable {
        private final EmbeddedChannel clock = new EmbeddedChannel();
        private final List<DefaultChannelPromise> connections = new ArrayList<>();
        private final OciNettyRangeGetTransport.CancellableChannelPool pool;

        private PoolFixture(int maximumConnections, int maximumPendingAcquires) {
            clock.freezeTime();
            pool = new OciNettyRangeGetTransport.CancellableChannelPool(new Bootstrap(), clock.eventLoop(),
                    maximumConnections, maximumPendingAcquires, 30_000L, ignored -> {
                        DefaultChannelPromise connecting =
                                new DefaultChannelPromise(new EmbeddedChannel(), clock.eventLoop());
                        connections.add(connecting);
                        return connecting;
                    });
        }

        @Override
        public void close() {
            assertTrue(pool.closeAsync().isSuccess());
            for (DefaultChannelPromise connection : connections) {
                ((EmbeddedChannel) connection.channel()).finishAndReleaseAll();
            }
            clock.finishAndReleaseAll();
        }
    }

    private static GetObjectRequest request(String objectName) {
        return GetObjectRequest.builder()
                .namespaceName("ns")
                .bucketName("bucket")
                .objectName(objectName)
                .range(new Range(0L, 0L))
                .build();
    }

    private static VectoredReadTarget target(ByteBuffer buffer) {
        return target(buffer, ignored -> { });
    }

    private static VectoredReadTarget target(ByteBuffer buffer, java.util.function.Consumer<String> responseETag) {
        return new VectoredReadTarget() {
            @Override
            public void responseETag(String eTag) {
                responseETag.accept(eTag);
            }

            @Override
            public void reset() {
                buffer.clear();
            }

            @Override
            public int remaining() {
                return buffer.remaining();
            }

            @Override
            public void write(ByteBuffer source) {
                buffer.put(source);
            }
        };
    }
}
