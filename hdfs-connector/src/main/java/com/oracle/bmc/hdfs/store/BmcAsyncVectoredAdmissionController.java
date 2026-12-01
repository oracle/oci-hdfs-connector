/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.concurrent.CompletableFuture;

/** Nonblocking joint limiter for asynchronous vectored request and byte capacity. */
final class BmcAsyncVectoredAdmissionController {
    private final int maximumRequests;
    private final int maximumPendingRequests;
    private final long maximumInFlightBytes;
    private final ArrayDeque<PendingRequest> pending = new ArrayDeque<>();

    private int activeRequests;
    private long activeBytes;
    private int pendingHighWaterMark;
    private long rejectedRequests;

    BmcAsyncVectoredAdmissionController(
            int maximumRequests, int maximumPendingRequests, long maximumInFlightBytes) {
        this.maximumRequests = maximumRequests;
        this.maximumPendingRequests = maximumPendingRequests;
        this.maximumInFlightBytes = maximumInFlightBytes;
    }

    CompletableFuture<Reservation> acquire(int requestBytes) {
        if (requestBytes < 0) {
            CompletableFuture<Reservation> failure = new CompletableFuture<>();
            failure.completeExceptionally(
                    new IllegalArgumentException("requestBytes must not be negative"));
            return failure;
        }

        Grant grant;
        CompletableFuture<Reservation> result;
        synchronized (this) {
            removeCancelledLocked();
            if (maximumInFlightBytes > 0 && requestBytes > maximumInFlightBytes) {
                CompletableFuture<Reservation> failure = new CompletableFuture<>();
                failure.completeExceptionally(new IllegalArgumentException(
                        "Vectored request bytes " + requestBytes
                                + " exceed maximum in-flight bytes " + maximumInFlightBytes));
                return failure;
            }
            PendingRequest request = new PendingRequest(requestBytes);
            if (pending.isEmpty() && canAdmit(requestBytes)) {
                return CompletableFuture.completedFuture(admit(requestBytes));
            }
            if (pending.size() >= maximumPendingRequests) {
                rejectedRequests++;
                CompletableFuture<Reservation> failure = new CompletableFuture<>();
                failure.completeExceptionally(new AsyncQueueFullException());
                return failure;
            }
            pending.addLast(request);
            pendingHighWaterMark = Math.max(pendingHighWaterMark, pending.size());
            grant = drainLocked();
            result = request.future;
        }
        completeGrants(grant);
        return result;
    }

    void release(Reservation reservation) {
        completeGrants(releaseAndDrain(reservation));
    }

    private Grant releaseAndDrain(Reservation reservation) {
        if (reservation == null || !reservation.releaseOnce()) {
            return null;
        }
        synchronized (this) {
            activeRequests--;
            activeBytes -= reservation.reservedBytes;
            if (activeRequests < 0 || activeBytes < 0) {
                throw new IllegalStateException("Async vectored admission released too many times");
            }
            return drainLocked();
        }
    }

    /** Reserves at most one grant so no reservation waits behind another future's callback. */
    private Grant drainLocked() {
        Iterator<PendingRequest> iterator = pending.iterator();
        while (iterator.hasNext()) {
            PendingRequest request = iterator.next();
            if (request.future.isCancelled()) {
                iterator.remove();
                continue;
            }
            if (canAdmit(request.requestBytes)) {
                iterator.remove();
                return new Grant(request, admit(request.requestBytes));
            }
        }
        return null;
    }

    /** Completes futures outside synchronization so allocation/signing cannot run under the lock. */
    private void completeGrants(Grant first) {
        Grant grant = first;
        while (grant != null) {
            if (grant.request.future.complete(grant.reservation)) {
                synchronized (this) {
                    grant = drainLocked();
                }
            } else {
                grant = releaseAndDrain(grant.reservation);
            }
        }
    }

    private boolean canAdmit(int requestBytes) {
        if (activeRequests >= maximumRequests) {
            return false;
        }
        long reservation = reservationBytes(requestBytes);
        return maximumInFlightBytes == 0
                || activeBytes <= maximumInFlightBytes - reservation;
    }

    private Reservation admit(int requestBytes) {
        long reservedBytes = reservationBytes(requestBytes);
        activeRequests++;
        activeBytes += reservedBytes;
        return new Reservation(reservedBytes);
    }

    private long reservationBytes(int requestBytes) {
        return maximumInFlightBytes == 0 ? 0L : Math.min(requestBytes, maximumInFlightBytes);
    }

    synchronized Snapshot snapshot() {
        removeCancelledLocked();
        return new Snapshot(
                activeRequests,
                pending.size(),
                activeBytes,
                pendingHighWaterMark,
                rejectedRequests);
    }

    private void removeCancelledLocked() {
        pending.removeIf(request -> request.future.isCancelled());
    }

    static final class Reservation {
        private final long reservedBytes;
        private boolean released;

        private Reservation(long reservedBytes) {
            this.reservedBytes = reservedBytes;
        }

        private synchronized boolean releaseOnce() {
            if (released) {
                return false;
            }
            released = true;
            return true;
        }
    }

    private static final class PendingRequest {
        private final int requestBytes;
        private final CompletableFuture<Reservation> future = new CompletableFuture<>();

        private PendingRequest(int requestBytes) {
            this.requestBytes = requestBytes;
        }
    }

    private static final class Grant {
        private final PendingRequest request;
        private final Reservation reservation;

        private Grant(PendingRequest request, Reservation reservation) {
            this.request = request;
            this.reservation = reservation;
        }
    }

    static final class Snapshot {
        final int activeRequests;
        final int pendingRequests;
        final long activeBytes;
        final int pendingHighWaterMark;
        final long rejectedRequests;

        private Snapshot(
                int activeRequests,
                int pendingRequests,
                long activeBytes,
                int pendingHighWaterMark,
                long rejectedRequests) {
            this.activeRequests = activeRequests;
            this.pendingRequests = pendingRequests;
            this.activeBytes = activeBytes;
            this.pendingHighWaterMark = pendingHighWaterMark;
            this.rejectedRequests = rejectedRequests;
        }
    }
}
