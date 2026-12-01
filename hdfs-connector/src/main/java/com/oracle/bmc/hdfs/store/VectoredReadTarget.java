/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Destination abstraction used by synchronous and Netty vectored range transports. */
interface VectoredReadTarget {
    /** Count each HTTP GET submitted to the channel, including transport-level retries. */
    default void requestDispatched() {}

    /** Validate response metadata before any payload is copied. */
    default void responseETag(String eTag) throws IOException {}

    void reset();

    int remaining();

    void write(ByteBuffer source) throws IOException;
}
