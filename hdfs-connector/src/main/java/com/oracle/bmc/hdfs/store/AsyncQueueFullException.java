/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import java.util.concurrent.RejectedExecutionException;

/** Thrown when the bounded async vectored-read admission queue cannot accept another request. */
public final class AsyncQueueFullException extends RejectedExecutionException {
    private static final long serialVersionUID = 1L;

    public AsyncQueueFullException() {
        super("Async vectored read queue is full");
    }
}
