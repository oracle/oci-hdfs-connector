/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

/** Receives metrics for a single OCI GetObject request with a byte range. */
public interface RangeGetMetricsListener {

    void recordRangeGet(
            long elapsedTimeMillis,
            long bytesRead,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count);

    default void recordVectoredRangeQueueWait(long elapsedTimeMillis) {}

    /** Records caller ranges submitted in one vectored read before connector-side merging. */
    default void recordVectoredReadRangeLogicalCount(int rangeCount) {}

    default void recordVectoredRangeGet(
            long elapsedTimeMillis,
            long bytesRead,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {}

    default void recordVectoredRangePhaseTimes(
            double getObjectTimeMillis,
            double responseReadTimeMillis,
            double bufferCopyTimeMillis,
            double bufferAllocationTimeMillis,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {}

    default void recordVectoredRequestSigningTime(
            double elapsedTimeMillis,
            Exception exception,
            int retryAttempts,
            int retry503Count,
            int retry429Count) {}

    default void recordVectoredBatchReadyTime(long elapsedTimeMillis, Exception exception) {}

    /** Emits one aggregate snapshot after every logical vectored-read call. */
    default void recordVectoredBatchStats(
            long logicalRanges,
            long physicalReads,
            long mergedRanges,
            long logicalBytes,
            long physicalBytes,
            long gapBytes,
            long wireAttempts,
            long rejectedExecutions,
            long cancelledReads,
            long etagViolations,
            int activeRequests,
            int pendingRequests,
            int pendingHighWaterMark,
            long activeBytes) {}
}
