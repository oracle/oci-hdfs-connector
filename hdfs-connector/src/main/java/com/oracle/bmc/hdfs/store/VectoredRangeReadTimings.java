/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

/** Mutable per-range timing accumulator shared by sync and async vectored transports. */
final class VectoredRangeReadTimings {
    long getObjectNanos;
    long inputStreamReadNanos;
    long byteBufferPutNanos;
    long bufferAllocationNanos;
    long requestSigningNanos;
    boolean requestSigningMeasured;

    double getObjectMillis() {
        return getObjectNanos / 1_000_000.0d;
    }

    double responseReadMillis() {
        return inputStreamReadNanos / 1_000_000.0d;
    }

    double bufferCopyMillis() {
        return byteBufferPutNanos / 1_000_000.0d;
    }

    double bufferAllocationMillis() {
        return bufferAllocationNanos / 1_000_000.0d;
    }

    double requestSigningMillis() {
        return requestSigningNanos / 1_000_000.0d;
    }
}
