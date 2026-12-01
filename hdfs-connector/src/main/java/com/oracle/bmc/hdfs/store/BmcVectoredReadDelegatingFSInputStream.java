/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.StreamCapabilitiesPolicy;
import org.apache.hadoop.fs.impl.StoreImplementationUtils;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.apache.hadoop.fs.statistics.IOStatisticsSnapshot;
import org.apache.hadoop.fs.statistics.IOStatisticsSource;
import org.apache.hadoop.fs.statistics.IOStatisticsSupport;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntFunction;

/**
 * Preserves a configured stream's sequential-read behavior while routing Hadoop vectored IO to
 * the connector's native ranged-GET implementation.
 *
 * <p>The two delegates have independent positions. Vectored reads are positioned operations and
 * therefore must not seek, populate, or invalidate the normal stream's in-memory/read-ahead
 * buffers.</p>
 */
public final class BmcVectoredReadDelegatingFSInputStream extends FSInputStream
        implements CanUnbuffer, StreamCapabilities, VectoredReadStatistics, IOStatisticsSource {

    private final FSInputStream sequentialStream;
    private final BmcVectoredFSInputStream vectoredStream;

    BmcVectoredReadDelegatingFSInputStream(
            FSInputStream sequentialStream,
            BmcVectoredFSInputStream vectoredStream) {
        this.sequentialStream = java.util.Objects.requireNonNull(
                sequentialStream, "sequentialStream");
        this.vectoredStream = java.util.Objects.requireNonNull(
                vectoredStream, "vectoredStream");
    }

    @Override
    public int read() throws IOException {
        return sequentialStream.read();
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        return sequentialStream.read(buffer, offset, length);
    }

    @Override
    public int available() throws IOException {
        return sequentialStream.available();
    }

    @Override
    public void seek(long position) throws IOException {
        sequentialStream.seek(position);
    }

    @Override
    public long getPos() throws IOException {
        return sequentialStream.getPos();
    }

    @Override
    public boolean seekToNewSource(long targetPosition) throws IOException {
        return sequentialStream.seekToNewSource(targetPosition);
    }

    @Override
    public int minSeekForVectorReads() {
        return vectoredStream.minSeekForVectorReads();
    }

    @Override
    public int maxReadSizeForVectorReads() {
        return vectoredStream.maxReadSizeForVectorReads();
    }

    @Override
    public void readVectored(
            List<? extends FileRange> ranges,
            IntFunction<ByteBuffer> allocate) throws IOException {
        vectoredStream.readVectored(ranges, allocate);
    }

    @Override
    public void readVectored(
            List<? extends FileRange> ranges,
            IntFunction<ByteBuffer> allocate,
            Consumer<ByteBuffer> release) throws IOException {
        vectoredStream.readVectored(ranges, allocate, release);
    }

    @Override
    public void unbuffer() {
        try {
            if (sequentialStream instanceof CanUnbuffer) {
                ((CanUnbuffer) sequentialStream).unbuffer();
            } else {
                StreamCapabilitiesPolicy.unbuffer(sequentialStream);
            }
        } finally {
            vectoredStream.unbuffer();
        }
    }

    @Override
    public boolean hasCapability(String capability) {
        if (StreamCapabilities.UNBUFFER.equalsIgnoreCase(capability)) {
            return sequentialStream instanceof CanUnbuffer
                    && vectoredStream.hasCapability(capability);
        }
        return StreamCapabilities.VECTOREDIO.equalsIgnoreCase(capability)
                || StoreImplementationUtils.hasCapability(sequentialStream, capability)
                || StoreImplementationUtils.hasCapability(vectoredStream, capability);
    }

    @Override
    public IOStatistics getIOStatistics() {
        IOStatisticsSnapshot combined = new IOStatisticsSnapshot();
        IOStatistics sequentialStatistics =
                IOStatisticsSupport.retrieveIOStatistics(sequentialStream);
        if (sequentialStatistics != null) {
            combined.aggregate(sequentialStatistics);
        }
        IOStatistics vectoredStatistics = vectoredStream.getIOStatistics();
        if (vectoredStatistics != null) {
            combined.aggregate(vectoredStatistics);
        }
        return combined;
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        try {
            sequentialStream.close();
        } catch (IOException e) {
            failure = e;
        }
        try {
            vectoredStream.close();
        } catch (IOException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public long getVectoredReadOperations() {
        return vectoredStream.getVectoredReadOperations();
    }

    @Override
    public long getVectoredRangesRequested() {
        return vectoredStream.getVectoredRangesRequested();
    }

    @Override
    public long getVectoredRangesMerged() {
        return vectoredStream.getVectoredRangesMerged();
    }

    @Override
    public long getVectoredBytesDiscarded() {
        return vectoredStream.getVectoredBytesDiscarded();
    }

    @Override
    public long getVectoredGetRequests() {
        return vectoredStream.getVectoredGetRequests();
    }

    @Override
    public long getVectoredBytesRead() {
        return vectoredStream.getVectoredBytesRead();
    }

    @Override
    public long getChangeDetectionViolations() {
        return vectoredStream.getChangeDetectionViolations();
    }

    @Override
    public long getVectoredReadExceptions() {
        return vectoredStream.getVectoredReadExceptions();
    }
}
