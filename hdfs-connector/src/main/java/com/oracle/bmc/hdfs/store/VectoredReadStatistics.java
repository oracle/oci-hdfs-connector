/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

/**
 * Snapshot-style access to counters maintained by a vectored input stream.
 */
public interface VectoredReadStatistics {
    long getVectoredReadOperations();

    long getVectoredRangesRequested();

    long getVectoredRangesMerged();

    long getVectoredBytesDiscarded();

    /** Actual HTTP GET attempts observed at the OCI SDK transport boundary, including retries. */
    default long getVectoredGetRequests() {
        return 0;
    }

    /** Object payload bytes consumed from successful ranged GET response bodies. */
    default long getVectoredBytesRead() {
        return 0;
    }

    long getChangeDetectionViolations();

    long getVectoredReadExceptions();
}
