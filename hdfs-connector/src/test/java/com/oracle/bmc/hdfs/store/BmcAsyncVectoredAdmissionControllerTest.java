/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.Test;

/** Tests nonblocking async vectored admission and its bounded pending queue. */
public class BmcAsyncVectoredAdmissionControllerTest {
    @Test
    public void releasesByteReservationToCompletePendingRequest() throws Exception {
        BmcAsyncVectoredAdmissionController controller =
                new BmcAsyncVectoredAdmissionController(2, 2, 2L);

        BmcAsyncVectoredAdmissionController.Reservation first = controller.acquire(2).get();
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> second = controller.acquire(2);
        assertFalse("Admission must wait without blocking an executor worker", second.isDone());

        controller.release(first);

        assertTrue(second.isDone());
        controller.release(second.get());
    }

    @Test
    public void rejectsWhenPendingQueueIsFull() throws Exception {
        BmcAsyncVectoredAdmissionController controller =
                new BmcAsyncVectoredAdmissionController(1, 1, 0L);
        BmcAsyncVectoredAdmissionController.Reservation first = controller.acquire(1).get();
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> pending = controller.acquire(1);
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> rejected = controller.acquire(1);

        assertFalse(pending.isDone());
        try {
            rejected.get();
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() instanceof AsyncQueueFullException);
            controller.release(first);
            controller.release(pending.get());
            return;
        }
        throw new AssertionError("Expected the bounded async queue to reject the third request");
    }

    @Test
    public void completesAdmissionCallbacksOutsideControllerLock() throws Exception {
        BmcAsyncVectoredAdmissionController controller =
                new BmcAsyncVectoredAdmissionController(1, 1, 2L);
        BmcAsyncVectoredAdmissionController.Reservation first = controller.acquire(2).get();
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> pending =
                controller.acquire(2);
        CountDownLatch callbackStarted = new CountDownLatch(1);
        CountDownLatch allowCallbackToFinish = new CountDownLatch(1);
        pending.thenRun(() -> {
            callbackStarted.countDown();
            try {
                allowCallbackToFinish.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        ExecutorService releaser = Executors.newFixedThreadPool(2);
        try {
            releaser.submit(() -> controller.release(first));
            assertTrue(callbackStarted.await(5, TimeUnit.SECONDS));
            assertTrue("A user callback must not retain the admission lock",
                    releaser.submit(controller::snapshot).get(1, TimeUnit.SECONDS) != null);
        } finally {
            allowCallbackToFinish.countDown();
            releaser.shutdownNow();
            controller.release(pending.get(5, TimeUnit.SECONDS));
        }
    }

    /**
     * Reproduces capacity retained by cancelled grants that have been removed from the pending
     * queue but have not yet been published to their futures.
     *
     * <p>Releasing the three-byte reservation makes three one-byte requests eligible at once, so
     * {@code drainLocked()} reserves all three before {@code completeGrants()} publishes any of
     * them. The first future's inline callback blocks publication. Cancelling the second and third
     * futures during that callback does not release their already-counted reservations until the
     * callback returns. A healthy request therefore remains queued even though two request and byte
     * slots logically belong to cancelled work.</p>
     */
    @Test
    public void cancelledUnpublishedGrantsDoNotRetainCapacityBehindBlockingCallback()
            throws Exception {
        BmcAsyncVectoredAdmissionController controller =
                new BmcAsyncVectoredAdmissionController(3, 4, 3L);
        BmcAsyncVectoredAdmissionController.Reservation active = controller.acquire(3).get();
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> first =
                controller.acquire(1);
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> second =
                controller.acquire(1);
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> third =
                controller.acquire(1);
        CountDownLatch firstCallbackStarted = new CountDownLatch(1);
        CountDownLatch allowFirstCallbackToFinish = new CountDownLatch(1);
        first.thenRun(() -> {
            firstCallbackStarted.countDown();
            try {
                allowFirstCallbackToFinish.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
        });

        ExecutorService releaser = Executors.newSingleThreadExecutor();
        Future<?> releaseTask = releaser.submit(() -> controller.release(active));
        CompletableFuture<BmcAsyncVectoredAdmissionController.Reservation> healthy = null;
        try {
            assertTrue(firstCallbackStarted.await(5, TimeUnit.SECONDS));

            assertTrue(second.cancel(true));
            assertTrue(third.cancel(true));

            healthy = controller.acquire(1);
            assertTrue(
                    "Cancelled grants that have not been published must not retain capacity",
                    healthy.isDone());
        } finally {
            allowFirstCallbackToFinish.countDown();
            releaseTask.get(5, TimeUnit.SECONDS);
            controller.release(first.get(5, TimeUnit.SECONDS));
            if (healthy != null) {
                controller.release(healthy.get(5, TimeUnit.SECONDS));
            }
            releaser.shutdownNow();
        }
    }
}
