/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import java.io.IOException;
import java.io.InputStream;
import java.io.ByteArrayInputStream;

import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem.Statistics;

import java.util.function.Supplier;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.util.StreamUtils;

/**
 * {@link FSInputStream} implementation that backs the entire file into memory (using a byte array).
 */
public class BmcInMemoryFSInputStream extends BmcFSInputStream
        implements CanUnbuffer, StreamCapabilities {
    private boolean emptyEofBuffer;

    public BmcInMemoryFSInputStream(
            final ObjectStorage objectStorage,
            final FileStatus status,
            final Supplier<GetObjectRequest.Builder> requestBuilder,
            final int readMaxRetries,
            final Statistics statistics,
            final RetryMetricsCollector rmc) {
        super(objectStorage, status, requestBuilder, readMaxRetries, statistics, rmc);
    }

    @Override
    protected long doSeek(final long position) throws IOException {
        if (emptyEofBuffer) {
            // The EOF sentinel is not a full-file buffer. A backward seek must reload the object.
            unbuffer();
        }
        // array backed, just reset and skip
        // first validate state to ensure we buffered the entire object into memory
        super.validateState(0);
        final InputStream sourceInputStream = super.getSourceInputStream();
        sourceInputStream.reset();
        return sourceInputStream.skip(position);
    }

    @Override
    protected InputStream wrap(final InputStream rawInputStream) throws IOException {
        try (InputStream response = rawInputStream) {
            return StreamUtils.createByteArrayInputStream(IOUtils.toByteArray(response));
        }
    }

    @Override
    protected void validateState(final long startPosition) throws IOException {
        checkNotClosed();
        if (getSourceInputStream() == null) {
            if (startPosition == status.getLen()) {
                // Releasing a consumed buffer must not cause read()/available() at EOF to
                // download the entire object again. Empty objects also need no payload GET.
                setSourceInputStream(new ByteArrayInputStream(new byte[0]));
                emptyEofBuffer = true;
                return;
            }
            // doSeek() treats buffer offsets as absolute file positions, so rebuilding after
            // unbuffer() must retain the full-file buffer invariant rather than cache a suffix.
            super.validateState(0);
            long skipped = getSourceInputStream().skip(startPosition);
            if (skipped != startPosition) {
                throw new IOException("Unable to restore in-memory stream position " + startPosition);
            }
            currentPosition = startPosition;
        } else {
            super.validateState(startPosition);
        }
    }

    @Override
    public void unbuffer() {
        super.unbuffer();
        emptyEofBuffer = false;
    }
}
