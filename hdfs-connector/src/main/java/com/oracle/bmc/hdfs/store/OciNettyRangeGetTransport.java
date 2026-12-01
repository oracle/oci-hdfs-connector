/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.auth.BasicAuthenticationDetailsProvider;
import com.oracle.bmc.auth.RefreshableOnNotAuthenticatedProvider;
import com.oracle.bmc.http.signing.RequestSigner;
import com.oracle.bmc.http.signing.SigningStrategy;
import com.oracle.bmc.http.signing.internal.DefaultRequestSignerFactory;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorageClient;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.handler.codec.PrematureChannelClosureException;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.timeout.ReadTimeoutException;
import io.netty.handler.timeout.ReadTimeoutHandler;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.PromiseCombiner;
import io.netty.util.concurrent.ScheduledFuture;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import javax.net.ssl.SSLException;
import lombok.extern.slf4j.Slf4j;

/**
 * Streams signed OCI Object Storage GET responses directly from Netty HTTP content frames into the
 * caller-provided buffer. A channel carries one request at a time and is returned to the pool when
 * its range future completes.
 */
@Slf4j
final class OciNettyRangeGetTransport implements AsyncRangeGetTransport {
    private static final long CHANNEL_ACQUIRE_TIMEOUT_MILLIS = 30_000L;
    private static final AtomicInteger REFRESH_THREAD_SEQUENCE = new AtomicInteger();
    private static final AtomicInteger SIGNING_THREAD_SEQUENCE = new AtomicInteger();

    private final URI endpoint;
    private final String hostHeader;
    private final RequestSigner signer;
    private final RefreshableOnNotAuthenticatedProvider<?> refreshableProvider;
    private final ExecutorService credentialRefreshExecutor;
    private final ThreadPoolExecutor signingExecutor;
    private final Set<CompletableFuture<Void>> pendingReads = ConcurrentHashMap.newKeySet();
    private final NioEventLoopGroup eventLoopGroup;
    private final CancellableChannelPool channelPool;
    private final int readTimeoutMillis;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong credentialGeneration = new AtomicLong();
    private final Object refreshLock = new Object();
    private CompletableFuture<Void> refreshInProgress;

    OciNettyRangeGetTransport(
            String endpoint,
            BasicAuthenticationDetailsProvider authenticationDetailsProvider,
            int ioThreads,
            int maximumConnections,
            int maximumPendingAcquires,
            int connectionTimeoutMillis,
            int readTimeoutMillis)
            throws SSLException {
        this(
                endpoint,
                new DefaultRequestSignerFactory(SigningStrategy.STANDARD)
                        .createRequestSigner(ObjectStorageClient.SERVICE, authenticationDetailsProvider),
                refreshableProvider(authenticationDetailsProvider),
                ioThreads,
                maximumConnections,
                maximumPendingAcquires,
                connectionTimeoutMillis,
                readTimeoutMillis);
    }

    OciNettyRangeGetTransport(
            String endpoint,
            RequestSigner signer,
            int ioThreads,
            int maximumConnections,
            int maximumPendingAcquires,
            int connectionTimeoutMillis,
            int readTimeoutMillis)
            throws SSLException {
        this(
                endpoint,
                signer,
                null,
                ioThreads,
                maximumConnections,
                maximumPendingAcquires,
                connectionTimeoutMillis,
                readTimeoutMillis);
    }

    OciNettyRangeGetTransport(
            String endpoint,
            RequestSigner signer,
            RefreshableOnNotAuthenticatedProvider<?> refreshableProvider,
            int ioThreads,
            int maximumConnections,
            int maximumPendingAcquires,
            int connectionTimeoutMillis,
            int readTimeoutMillis)
            throws SSLException {
        this.endpoint = URI.create(endpoint);
        if (!"http".equalsIgnoreCase(this.endpoint.getScheme())
                && !"https".equalsIgnoreCase(this.endpoint.getScheme())) {
            throw new IllegalArgumentException("Unsupported async vectored endpoint: " + endpoint);
        }
        if (this.endpoint.getHost() == null) {
            throw new IllegalArgumentException("Async vectored endpoint must include a host: " + endpoint);
        }

        int port = port(this.endpoint);
        this.hostHeader = this.endpoint.getPort() == -1
                ? this.endpoint.getHost()
                : this.endpoint.getHost() + ":" + port;
        this.signer = signer;
        this.refreshableProvider = refreshableProvider;
        this.credentialRefreshExecutor = newCredentialRefreshExecutor(refreshableProvider);
        this.eventLoopGroup = new NioEventLoopGroup(ioThreads);
        this.readTimeoutMillis = readTimeoutMillis;

        SslContext sslContext = "https".equalsIgnoreCase(this.endpoint.getScheme())
                ? SslContextBuilder.forClient().build()
                : null;
        Bootstrap bootstrap = new Bootstrap()
                .group(eventLoopGroup)
                .channel(io.netty.channel.socket.nio.NioSocketChannel.class)
                .remoteAddress(this.endpoint.getHost(), port)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectionTimeoutMillis);
        bootstrap.handler(new ChannelInitializer<Channel>() {
            @Override
            protected void initChannel(Channel channel) {
                if (sslContext != null) {
                    channel.pipeline().addLast(sslContext.newHandler(
                            channel.alloc(), OciNettyRangeGetTransport.this.endpoint.getHost(), port));
                }
                channel.pipeline().addLast(new HttpClientCodec());
            }
        });
        this.channelPool = new CancellableChannelPool(bootstrap, eventLoopGroup.next(),
                maximumConnections, maximumPendingAcquires, CHANNEL_ACQUIRE_TIMEOUT_MILLIS,
                Bootstrap::connect);
        this.signingExecutor = new ThreadPoolExecutor(
                maximumConnections,
                maximumConnections,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(maximumPendingAcquires),
                runnable -> {
                    Thread thread = new Thread(runnable,
                            "oci-hdfs-vectored-signing-" + SIGNING_THREAD_SEQUENCE.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                },
                new ThreadPoolExecutor.AbortPolicy());
    }

    private static RefreshableOnNotAuthenticatedProvider<?> refreshableProvider(
            BasicAuthenticationDetailsProvider authenticationDetailsProvider) {
        return authenticationDetailsProvider instanceof RefreshableOnNotAuthenticatedProvider
                ? (RefreshableOnNotAuthenticatedProvider<?>) authenticationDetailsProvider
                : null;
    }

    private static ExecutorService newCredentialRefreshExecutor(
            RefreshableOnNotAuthenticatedProvider<?> refreshableProvider) {
        if (refreshableProvider == null) {
            return null;
        }
        return Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(
                    runnable,
                    "oci-hdfs-vectored-auth-refresh-" + REFRESH_THREAD_SEQUENCE.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
    }

    @Override
    public CompletableFuture<Void> read(
            GetObjectRequest request,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings) {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        pendingReads.add(completion);
        completion.whenComplete((ignored, failure) -> pendingReads.remove(completion));
        if (closed.get()) {
            completion.completeExceptionally(new IOException("Async vectored range transport is closed"));
            return completion;
        }

        startAttempt(request, target, expectedLength, timings, completion, false);
        return completion;
    }

    private void startAttempt(
            GetObjectRequest request,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings,
            CompletableFuture<Void> completion,
            boolean authenticationRetried) {
        if (completion.isDone()) {
            return;
        }
        if (closed.get()) {
            completion.completeExceptionally(new IOException("Async vectored range transport is closed"));
            return;
        }
        long submittedAtNanos = System.nanoTime();
        AtomicReference<VectoredReadTarget> destination = new AtomicReference<>(target);
        FutureTask<Void> signing = new FutureTask<>(() -> {
            if (completion.isDone()) {
                return null;
            }
            try {
                URI uri = requestUri(request);
                Map<String, List<String>> requestHeaders = headers(request);
                long generation = credentialGeneration.get();
                Map<String, String> signedHeaders;
                long signingStartedAtNanos = System.nanoTime();
                try {
                    // Resolving a key ID can synchronously refresh credentials. No channel or
                    // Netty event loop is owned by this worker while the signer is running.
                    signedHeaders = signer.signRequest(uri, HttpMethod.GET.name(), requestHeaders, null);
                } finally {
                    timings.requestSigningMeasured = true;
                    timings.requestSigningNanos += System.nanoTime() - signingStartedAtNanos;
                }
                for (Map.Entry<String, String> header : signedHeaders.entrySet()) {
                    requestHeaders.put(header.getKey().toLowerCase(Locale.ROOT),
                            Collections.singletonList(header.getValue()));
                }
                VectoredReadTarget signedTarget = destination.get();
                if (signedTarget != null && !completion.isDone()) {
                    if (closed.get()) {
                        completion.completeExceptionally(
                                new IOException("Async vectored range transport is closed"));
                    } else {
                        acquireAndDispatch(request, uri, requestHeaders, generation, signedTarget,
                                expectedLength, timings, submittedAtNanos, completion, authenticationRetried);
                    }
                }
            } catch (Throwable failure) {
                completion.completeExceptionally(failure);
            }
            return null;
        });
        try {
            signingExecutor.execute(signing);
        } catch (RuntimeException rejected) {
            completion.completeExceptionally(rejected);
        }
        // Register after submission so cancellation before enqueueing also removes the task.
        completion.whenComplete((ignored, failure) -> {
            // A cancelled signer may ignore interruption. It must not retain caller buffers.
            destination.set(null);
            if (completion.isCancelled() || closed.get()) {
                signing.cancel(true);
            }
            signingExecutor.remove(signing);
        });
    }

    private void acquireAndDispatch(
            GetObjectRequest request,
            URI requestUri,
            Map<String, List<String>> signedHeaders,
            long credentialGenerationAtSigning,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings,
            long submittedAtNanos,
            CompletableFuture<Void> completion,
            boolean authenticationRetried) {
        PendingTarget destination = new PendingTarget(target, completion);
        Future<Channel> acquisition = channelPool.acquire();
        completion.whenComplete((ignored, failure) -> acquisition.cancel(false));
        acquisition.addListener(acquired -> {
            if (!acquired.isSuccess()) {
                completion.completeExceptionally(acquired.cause());
                return;
            }
            Channel channel = (Channel) acquired.getNow();
            try {
                channel.eventLoop().execute(() -> {
                    VectoredReadTarget acquiredTarget = destination.take();
                    if (acquiredTarget == null || completion.isDone()) {
                        channelPool.release(channel);
                    } else {
                        dispatch(channel, request, requestUri, signedHeaders, credentialGenerationAtSigning,
                                acquiredTarget, expectedLength, timings, submittedAtNanos,
                                completion, authenticationRetried);
                    }
                });
            } catch (RuntimeException rejected) {
                channel.close().addListener(ignored -> channelPool.release(channel));
                completion.completeExceptionally(rejected);
            }
        });
    }

    private void dispatch(
            Channel channel,
            GetObjectRequest request,
            URI requestUri,
            Map<String, List<String>> signedHeaders,
            long credentialGenerationAtSigning,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings,
            long submittedAtNanos,
            CompletableFuture<Void> completion,
            boolean authenticationRetried) {
        if (completion.isDone()) {
            channelPool.release(channel);
            return;
        }
        if (closed.get()) {
            channelPool.release(channel);
            completion.completeExceptionally(new IOException("Async vectored range transport is closed"));
            return;
        }

        ReadTimeoutHandler readTimeoutHandler = new ReadTimeoutHandler(
                readTimeoutMillis, java.util.concurrent.TimeUnit.MILLISECONDS);
        RangeGetHandler handler = new RangeGetHandler(
                channel,
                readTimeoutHandler,
                request,
                requestUri,
                request.getRange(),
                target,
                expectedLength,
                timings,
                submittedAtNanos,
                completion,
                authenticationRetried,
                credentialGenerationAtSigning);
        channel.pipeline().addLast(readTimeoutHandler);
        channel.pipeline().addLast(handler);
        completion.whenComplete((ignored, failure) -> {
            if (completion.isCancelled() || closed.get()) {
                handler.cancel();
            }
        });
        if (completion.isDone() || closed.get()) {
            handler.cancel();
            return;
        }

        try {
            DefaultFullHttpRequest nettyRequest = new DefaultFullHttpRequest(
                    HttpVersion.HTTP_1_1, HttpMethod.GET, requestTarget(requestUri));
            for (Map.Entry<String, List<String>> header : signedHeaders.entrySet()) {
                for (String value : header.getValue()) {
                    nettyRequest.headers().add(header.getKey(), value);
                }
            }
            target.requestDispatched();
            channel.writeAndFlush(nettyRequest).addListener(written -> {
                if (!written.isSuccess()) {
                    handler.fail(written.cause());
                }
            });
        } catch (Throwable failure) {
            handler.fail(failure);
        }
    }

    private void retryAfterCredentialRefresh(
            GetObjectRequest request,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings,
            CompletableFuture<Void> completion,
            long failedCredentialGeneration,
            RangeGetStatusException unauthorized) {
        // A shared refresh can outlive any one read. Retain only a clearable holder in its
        // callback so cancelling this read does not pin its destination buffers until refresh ends.
        PendingTarget destination = new PendingTarget(target, completion);
        refreshCredentials(failedCredentialGeneration).whenComplete((ignored, refreshFailure) -> {
            VectoredReadTarget refreshedTarget = destination.take();
            if (refreshedTarget == null || completion.isDone()) {
                return;
            }
            if (refreshFailure != null) {
                IOException failure = new IOException(
                        "Unable to refresh authentication after HTTP 401", refreshFailure);
                failure.addSuppressed(unauthorized);
                LOG.warn(
                        "Unable to refresh authentication for async range GET: uri={}, range={}",
                        requestUri(request),
                        request.getRange(),
                        refreshFailure);
                completion.completeExceptionally(failure);
                return;
            }
            if (closed.get()) {
                completion.completeExceptionally(
                        new IOException("Async vectored range transport is closed"));
                return;
            }
            try {
                // A 401 is handled before any response body is copied. Starting the retry
                // therefore needs no buffer reset and remains safe if cancellation wins here.
                startAttempt(request, refreshedTarget, expectedLength, timings, completion, true);
            } catch (Throwable retryFailure) {
                completion.completeExceptionally(retryFailure);
            }
        });
    }

    /** Clears caller-buffer ownership while asynchronous acquisition or credential refresh is pending. */
    static final class PendingTarget {
        private final AtomicReference<VectoredReadTarget> target;

        PendingTarget(VectoredReadTarget target, CompletableFuture<Void> completion) {
            this.target = new AtomicReference<>(target);
            completion.whenComplete((ignored, failure) -> this.target.set(null));
        }

        VectoredReadTarget take() {
            return target.getAndSet(null);
        }
    }

    private CompletableFuture<Void> refreshCredentials(long failedCredentialGeneration) {
        synchronized (refreshLock) {
            if (closed.get()) {
                return failedFuture(new IOException("Async vectored range transport is closed"));
            }
            if (credentialGeneration.get() != failedCredentialGeneration) {
                return CompletableFuture.completedFuture(null);
            }
            if (refreshInProgress != null) {
                return refreshInProgress;
            }

            CompletableFuture<Void> refresh = new CompletableFuture<>();
            refreshInProgress = refresh;
            try {
                credentialRefreshExecutor.execute(() -> {
                    Throwable failure = null;
                    try {
                        refreshableProvider.refresh();
                        credentialGeneration.incrementAndGet();
                    } catch (Throwable refreshFailure) {
                        failure = refreshFailure;
                    }
                    synchronized (refreshLock) {
                        if (refreshInProgress == refresh) {
                            refreshInProgress = null;
                        }
                    }
                    if (failure == null) {
                        refresh.complete(null);
                    } else {
                        refresh.completeExceptionally(failure);
                    }
                });
            } catch (RuntimeException rejected) {
                refreshInProgress = null;
                refresh.completeExceptionally(rejected);
            }
            return refresh;
        }
    }

    private static CompletableFuture<Void> failedFuture(Throwable failure) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        result.completeExceptionally(failure);
        return result;
    }

    private Map<String, List<String>> headers(GetObjectRequest request) {
        Map<String, List<String>> headers = new LinkedHashMap<>();
        headers.put(HttpHeaderNames.HOST.toString(), Collections.singletonList(hostHeader));
        if (request.getRange() != null) {
            headers.put(HttpHeaderNames.RANGE.toString(), Collections.singletonList(request.getRange().toString()));
        }
        addHeader(headers, "opc-client-request-id", request.getOpcClientRequestId());
        addHeader(headers, "if-match", request.getIfMatch());
        addHeader(headers, "if-none-match", request.getIfNoneMatch());
        addHeader(headers, "opc-sse-customer-algorithm", request.getOpcSseCustomerAlgorithm());
        addHeader(headers, "opc-sse-customer-key", request.getOpcSseCustomerKey());
        addHeader(headers, "opc-sse-customer-key-sha256", request.getOpcSseCustomerKeySha256());
        return headers;
    }

    private static void addHeader(Map<String, List<String>> headers, String name, String value) {
        if (value != null) {
            headers.put(name, Collections.singletonList(value));
        }
    }

    private URI requestUri(GetObjectRequest request) {
        String path = "/n/" + encodePathSegment(request.getNamespaceName())
                + "/b/" + encodePathSegment(request.getBucketName())
                + "/o/" + encodeObjectName(request.getObjectName());
        StringBuilder query = new StringBuilder();
        appendQuery(query, "versionId", request.getVersionId());
        appendQuery(query, "httpResponseContentDisposition", request.getHttpResponseContentDisposition());
        appendQuery(query, "httpResponseCacheControl", request.getHttpResponseCacheControl());
        appendQuery(query, "httpResponseContentType", request.getHttpResponseContentType());
        appendQuery(query, "httpResponseContentLanguage", request.getHttpResponseContentLanguage());
        appendQuery(query, "httpResponseContentEncoding", request.getHttpResponseContentEncoding());
        appendQuery(query, "httpResponseExpires", request.getHttpResponseExpires());
        StringBuilder uri = new StringBuilder()
                .append(endpoint.getScheme())
                .append("://")
                .append(endpoint.getRawAuthority())
                .append(path);
        if (query.length() > 0) {
            uri.append('?').append(query);
        }
        return URI.create(uri.toString());
    }

    private static void appendQuery(StringBuilder query, String name, String value) {
        if (value == null) {
            return;
        }
        if (query.length() > 0) {
            query.append('&');
        }
        query.append(encodePathSegment(name)).append('=').append(encodePathSegment(value));
    }

    private static String requestTarget(URI uri) {
        return uri.getRawQuery() == null ? uri.getRawPath() : uri.getRawPath() + "?" + uri.getRawQuery();
    }

    private static String encodePathSegment(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20");
        } catch (UnsupportedEncodingException e) {
            throw new IllegalStateException("UTF-8 must be supported", e);
        }
    }

    private static String encodeObjectName(String value) {
        return encodePathSegment(value).replace("%2F", "/").replace("%2f", "/");
    }

    private static int port(URI endpoint) {
        if (endpoint.getPort() != -1) {
            return endpoint.getPort();
        }
        return "https".equalsIgnoreCase(endpoint.getScheme()) ? 443 : 80;
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            for (CompletableFuture<Void> completion : pendingReads) {
                completion.completeExceptionally(new IOException("Async vectored range transport is closed"));
            }
            signingExecutor.shutdownNow();
            if (credentialRefreshExecutor != null) {
                CompletableFuture<Void> refresh;
                synchronized (refreshLock) {
                    refresh = refreshInProgress;
                    refreshInProgress = null;
                }
                if (refresh != null) {
                    refresh.completeExceptionally(
                            new IOException("Async vectored range transport is closed"));
                }
                credentialRefreshExecutor.shutdownNow();
            }
            channelPool.closeAsync().addListener(poolClose -> {
                if (!poolClose.isSuccess()) {
                    LOG.warn("Failed to close async vectored channel pool", poolClose.cause());
                }
                eventLoopGroup.shutdownGracefully();
            });
        }
    }

    /**
     * Bounded channel reuse with cancellable acquisition. Netty's FixedChannelPool does not
     * remove cancelled waiters or cancel their connect attempts, so it cannot own read buffers.
     * All state below is confined to one executor; channels may use any transport event loop.
     */
    static final class CancellableChannelPool {
        private final Bootstrap bootstrap;
        private final EventExecutor executor;
        private final int maximumConnections;
        private final int maximumPendingAcquires;
        private final long acquireTimeoutMillis;
        private final Function<Bootstrap, ChannelFuture> connect;
        private final ArrayDeque<Channel> idle = new ArrayDeque<>();
        private final ArrayDeque<Acquisition> pending = new ArrayDeque<>();
        private final Map<Channel, Acquisition> borrowed = new IdentityHashMap<>();
        private final Promise<Void> closeFuture;
        private boolean closed;

        CancellableChannelPool(Bootstrap bootstrap, EventExecutor executor, int maximumConnections,
                int maximumPendingAcquires, long acquireTimeoutMillis,
                Function<Bootstrap, ChannelFuture> connect) {
            this.bootstrap = bootstrap;
            this.executor = executor;
            this.maximumConnections = maximumConnections;
            this.maximumPendingAcquires = maximumPendingAcquires;
            this.acquireTimeoutMillis = acquireTimeoutMillis;
            this.connect = connect;
            this.closeFuture = executor.newPromise();
        }

        Future<Channel> acquire() {
            Acquisition acquisition = new Acquisition(executor.newPromise());
            acquisition.promise.addListener(done -> {
                if (done.isCancelled()) {
                    cancel(acquisition);
                }
            });
            execute(() -> {
                if (acquisition.promise.isDone()) {
                    return;
                }
                if (closed) {
                    acquisition.promise.tryFailure(new IOException("Async channel pool is closed"));
                } else if (pending.isEmpty() && borrowed.size() < maximumConnections) {
                    start(acquisition);
                } else if (pending.size() >= maximumPendingAcquires) {
                    acquisition.promise.tryFailure(new AsyncQueueFullException());
                } else {
                    pending.addLast(acquisition);
                    acquisition.timeout = executor.schedule(() -> {
                        if (pending.remove(acquisition)) {
                            acquisition.promise.tryFailure(
                                    new IOException("Async channel acquisition timed out"));
                        }
                    }, acquireTimeoutMillis, TimeUnit.MILLISECONDS);
                    drain();
                }
            }, acquisition.promise);
            return acquisition.promise;
        }

        private void start(Acquisition acquisition) {
            if (acquisition.promise.isDone()) {
                return;
            }
            Channel channel;
            while ((channel = idle.pollFirst()) != null) {
                if (channel.isActive()) {
                    acquisition.channel = channel;
                    borrowed.put(channel, acquisition);
                    if (!acquisition.promise.trySuccess(channel)) {
                        cancel(acquisition);
                    }
                    return;
                }
                channel.close();
            }
            try {
                ChannelFuture connecting = connect.apply(bootstrap.clone());
                acquisition.connecting = connecting;
                acquisition.channel = connecting.channel();
                borrowed.put(acquisition.channel, acquisition);
                connecting.addListener(done -> execute(() -> connected(acquisition), acquisition.promise));
                // Cancellation may have completed on another thread during connect.apply().
                if (acquisition.promise.isCancelled()) {
                    cancel(acquisition);
                }
            } catch (RuntimeException failure) {
                acquisition.promise.tryFailure(failure);
            }
        }

        private void connected(Acquisition acquisition) {
            Channel channel = acquisition.channel;
            if (borrowed.get(channel) != acquisition) {
                channel.close();
                return;
            }
            ChannelFuture connecting = acquisition.connecting;
            if (connecting.isSuccess() && !closed && acquisition.promise.trySuccess(channel)) {
                acquisition.connecting = null;
                return;
            }
            borrowed.remove(channel);
            channel.close();
            if (!acquisition.promise.isDone()) {
                acquisition.promise.tryFailure(connecting.cause() != null
                        ? connecting.cause() : new IOException("Async channel pool is closed"));
            }
            drain();
        }

        private void cancel(Acquisition acquisition) {
            cancelTimeout(acquisition);
            if (pending.remove(acquisition)) {
                drain();
            } else if (acquisition.channel != null
                    && borrowed.get(acquisition.channel) == acquisition
                    && !acquisition.promise.isSuccess()) {
                borrowed.remove(acquisition.channel);
                if (acquisition.connecting != null) {
                    acquisition.connecting.cancel(false);
                }
                acquisition.channel.close();
                drain();
            }
        }

        private void drain() {
            while (!closed && borrowed.size() < maximumConnections) {
                Acquisition acquisition = pending.pollFirst();
                if (acquisition == null) {
                    return;
                }
                cancelTimeout(acquisition);
                start(acquisition);
            }
        }

        private void cancelTimeout(Acquisition acquisition) {
            if (acquisition.timeout != null) {
                acquisition.timeout.cancel(false);
                acquisition.timeout = null;
            }
        }

        Future<Void> release(Channel channel) {
            Promise<Void> released = executor.newPromise();
            execute(() -> {
                if (borrowed.remove(channel) == null) {
                    channel.close();
                    released.tryFailure(new IllegalArgumentException("Channel is not borrowed from this pool"));
                    return;
                }
                if (!closed && channel.isActive()) {
                    idle.addLast(channel);
                } else {
                    channel.close();
                }
                released.trySuccess(null);
                drain();
            }, released);
            return released;
        }

        Future<Void> closeAsync() {
            execute(() -> {
                if (closed) {
                    return;
                }
                closed = true;
                IOException failure = new IOException("Async channel pool is closed");
                for (Acquisition acquisition : pending) {
                    cancelTimeout(acquisition);
                    acquisition.promise.tryFailure(failure);
                }
                pending.clear();
                List<Acquisition> active = new ArrayList<>(borrowed.values());
                borrowed.clear();
                PromiseCombiner closing = new PromiseCombiner(executor);
                for (Acquisition acquisition : active) {
                    if (acquisition.connecting != null) {
                        acquisition.connecting.cancel(false);
                    }
                    acquisition.promise.tryFailure(failure);
                    closing.add(acquisition.channel.close());
                }
                Channel channel;
                while ((channel = idle.pollFirst()) != null) {
                    closing.add(channel.close());
                }
                closing.finish(closeFuture);
            }, closeFuture);
            return closeFuture;
        }

        private void execute(Runnable action, Promise<?> failureTarget) {
            try {
                if (executor.inEventLoop()) {
                    action.run();
                } else {
                    executor.execute(action);
                }
            } catch (RuntimeException failure) {
                failureTarget.tryFailure(failure);
            }
        }

        private static final class Acquisition {
            private final Promise<Channel> promise;
            private ScheduledFuture<?> timeout;
            private ChannelFuture connecting;
            private Channel channel;

            private Acquisition(Promise<Channel> promise) {
                this.promise = promise;
            }
        }
    }

    private final class RangeGetHandler extends SimpleChannelInboundHandler<HttpObject> {
        private final Channel channel;
        private final ReadTimeoutHandler readTimeoutHandler;
        private final GetObjectRequest request;
        private final URI requestUri;
        private final Range range;
        private final VectoredReadTarget target;
        private final int expectedLength;
        private final VectoredRangeReadTimings timings;
        private final long submittedAtNanos;
        private final CompletableFuture<Void> completion;
        private final boolean authenticationRetried;
        private final long credentialGenerationAtSigning;
        private final AtomicBoolean finished = new AtomicBoolean(false);
        private long bodyStartedAtNanos;
        private int received;

        private RangeGetHandler(
                Channel channel,
                ReadTimeoutHandler readTimeoutHandler,
                GetObjectRequest request,
                URI requestUri,
                Range range,
                VectoredReadTarget target,
                int expectedLength,
                VectoredRangeReadTimings timings,
                long submittedAtNanos,
                CompletableFuture<Void> completion,
                boolean authenticationRetried,
                long credentialGenerationAtSigning) {
            this.channel = channel;
            this.readTimeoutHandler = readTimeoutHandler;
            this.request = request;
            this.requestUri = requestUri;
            this.range = range;
            this.target = target;
            this.expectedLength = expectedLength;
            this.timings = timings;
            this.submittedAtNanos = submittedAtNanos;
            this.completion = completion;
            this.authenticationRetried = authenticationRetried;
            this.credentialGenerationAtSigning = credentialGenerationAtSigning;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, HttpObject message) {
            if (message.decoderResult().isFailure()) {
                fail(normalizeTransportFailure(message.decoderResult().cause()));
                return;
            }
            if (message instanceof HttpResponse) {
                HttpResponse response = (HttpResponse) message;
                if (response.status().code() < 200 || response.status().code() >= 300) {
                    RangeGetStatusException failure = new RangeGetStatusException(
                            response.status(), response.headers().get(HttpHeaderNames.RETRY_AFTER));
                    if (response.status().code() == 401
                            && refreshableProvider != null
                            && !authenticationRetried) {
                        retryAfterCredentialRefresh(failure);
                    } else {
                        fail(failure);
                    }
                    return;
                }
                try {
                    target.responseETag(response.headers().get(HttpHeaderNames.ETAG));
                } catch (IOException changed) {
                    fail(changed);
                    return;
                }
                long now = System.nanoTime();
                timings.getObjectNanos += now - submittedAtNanos;
                bodyStartedAtNanos = now;
            }
            if (message instanceof HttpContent) {
                ByteBuf content = ((HttpContent) message).content();
                int length = content.readableBytes();
                if (length > target.remaining() || received + length > expectedLength) {
                    fail(new IOException("Async range GET returned more bytes than requested"));
                    return;
                }
                long copyStartedAtNanos = System.nanoTime();
                try {
                    for (ByteBuffer nioBuffer :
                            content.nioBuffers(content.readerIndex(), length)) {
                        target.write(nioBuffer);
                    }
                } catch (IOException e) {
                    fail(e);
                    return;
                } finally {
                    timings.byteBufferPutNanos += System.nanoTime() - copyStartedAtNanos;
                }
                received += length;
            }
            if (message instanceof LastHttpContent) {
                if (received != expectedLength) {
                    fail(new IOException(
                            "Unexpected async range GET length: expected=" + expectedLength + ", actual=" + received));
                    return;
                }
                if (bodyStartedAtNanos != 0L) {
                    timings.inputStreamReadNanos += System.nanoTime() - bodyStartedAtNanos;
                }
                succeed();
            }
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            fail(normalizeTransportFailure(cause));
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) {
            fail(new IOException(
                    "Async range GET channel closed before the response completed: received="
                            + received
                            + ", expected="
                            + expectedLength));
            context.fireChannelInactive();
        }

        private void cancel() {
            fail(new IOException("Async vectored range GET cancelled"));
        }

        private Throwable normalizeTransportFailure(Throwable failure) {
            if (failure instanceof ReadTimeoutException) {
                return new IOException(
                        "Async range GET timed out waiting for response data: received="
                                + received
                                + ", expected="
                                + expectedLength,
                        failure);
            }
            if (failure instanceof PrematureChannelClosureException) {
                return new IOException(
                        "Async range GET channel closed before the response completed: received="
                                + received
                                + ", expected="
                                + expectedLength,
                        failure);
            }
            return failure;
        }

        private void succeed() {
            finish(null, true);
        }

        private void fail(Throwable failure) {
            if (finish(failure, false)) {
                LOG.warn(
                        "Async range GET failed: uri={}, range={}, receivedBytes={}, expectedBytes={}",
                        requestUri,
                        range,
                        received,
                        expectedLength,
                        failure);
            }
        }

        private void retryAfterCredentialRefresh(RangeGetStatusException unauthorized) {
            if (finishAttempt(false)) {
                OciNettyRangeGetTransport.this.retryAfterCredentialRefresh(
                        request,
                        target,
                        expectedLength,
                        timings,
                        completion,
                        credentialGenerationAtSigning,
                        unauthorized);
            }
        }

        private boolean finish(Throwable failure, boolean reusable) {
            if (!finishAttempt(reusable)) {
                return false;
            }
            if (failure == null) {
                completion.complete(null);
            } else {
                completion.completeExceptionally(failure);
            }
            return true;
        }

        private boolean finishAttempt(boolean reusable) {
            if (!finished.compareAndSet(false, true)) {
                return false;
            }
            if (channel.pipeline().context(this) != null) {
                channel.pipeline().remove(this);
            }
            if (channel.pipeline().context(readTimeoutHandler) != null) {
                channel.pipeline().remove(readTimeoutHandler);
            }
            if (reusable && channel.isActive()) {
                channelPool.release(channel);
            } else {
                channel.close().addListener(ignored -> channelPool.release(channel));
            }
            return true;
        }
    }

    static final class RangeGetStatusException extends IOException {
        private final int statusCode;
        private final long retryAfterMillis;

        private RangeGetStatusException(HttpResponseStatus status, String retryAfter) {
            super("Async range GET failed with HTTP status " + status.code() + " (" + status.reasonPhrase() + ")");
            this.statusCode = status.code();
            this.retryAfterMillis = parseRetryAfterMillis(retryAfter);
        }

        RangeGetStatusException(int statusCode, long retryAfterMillis) {
            super("Async range GET failed with HTTP status " + statusCode);
            this.statusCode = statusCode;
            this.retryAfterMillis = retryAfterMillis;
        }

        int getStatusCode() {
            return statusCode;
        }

        long getRetryAfterMillis() {
            return retryAfterMillis;
        }

        private static long parseRetryAfterMillis(String value) {
            if (value == null) {
                return -1L;
            }
            try {
                return Math.multiplyExact(Long.parseLong(value.trim()), 1000L);
            } catch (RuntimeException ignored) {
                try {
                    java.time.ZonedDateTime retryAt = java.time.ZonedDateTime.parse(
                            value, java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME);
                    return Math.max(0L, java.time.Duration.between(
                            java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC), retryAt)
                            .toMillis());
                } catch (RuntimeException invalidDate) {
                    return -1L;
                }
            }
        }
    }
}
