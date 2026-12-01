/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import java.util.concurrent.CompletableFuture;

/** Nonblocking transport used only by the optional native vectored-read path. */
interface AsyncRangeGetTransport extends AutoCloseable {
    CompletableFuture<Void> read(
            GetObjectRequest request,
            VectoredReadTarget target,
            int expectedLength,
            VectoredRangeReadTimings timings);

    @Override
    void close();
}
