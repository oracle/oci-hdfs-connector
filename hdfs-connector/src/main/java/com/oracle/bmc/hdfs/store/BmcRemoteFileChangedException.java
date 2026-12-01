/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathIOException;

/**
 * Raised when Object Storage rejects a conditional range request because the object changed after
 * the stream was opened.
 */
final class BmcRemoteFileChangedException extends PathIOException {

    BmcRemoteFileChangedException(
            Path path, String expectedETag, long offset, int length, Throwable cause) {
        super(
                path == null ? "unknown" : path.toString(),
                String.format(
                        "Remote object changed during vectored read: If-Match ETag %s was rejected for range [%d, %d)",
                        expectedETag,
                        offset,
                        offset + length),
                cause);
        setOperation("readVectored");
    }
}
