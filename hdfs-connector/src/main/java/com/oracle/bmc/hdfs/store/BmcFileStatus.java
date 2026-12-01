/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import lombok.Getter;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;

/**
 * Connector-internal file status which retains the Object Storage entity tag returned by HEAD.
 *
 * <p>Hadoop's {@link FileStatus} has no version field. Retaining the ETag here lets a stream
 * condition every ranged GET on the same object version without issuing another metadata request
 * during {@code open()}.</p>
 */
final class BmcFileStatus extends FileStatus {

    @Getter private final String eTag;

    BmcFileStatus(
            long length,
            boolean isDirectory,
            int blockReplication,
            long blockSize,
            long modificationTime,
            Path path,
            String eTag) {
        super(length, isDirectory, blockReplication, blockSize, modificationTime, path);
        this.eTag = eTag;
    }
}
