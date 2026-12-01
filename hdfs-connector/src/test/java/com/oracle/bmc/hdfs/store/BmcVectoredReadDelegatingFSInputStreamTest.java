/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.hdfs.monitoring.StatsMonitorInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.statistics.IOStatistics;
import org.apache.hadoop.fs.statistics.impl.IOStatisticsBinding;
import org.apache.hadoop.fs.statistics.impl.IOStatisticsStore;
import org.junit.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntFunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.withSettings;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_OPERATIONS;
import static org.apache.hadoop.fs.statistics.StreamStatisticNames.STREAM_READ_VECTORED_OPERATIONS;

public class BmcVectoredReadDelegatingFSInputStreamTest {

    @Test
    public void delegatesSequentialAndVectoredOperationsIndependently() throws Exception {
        FSInputStream sequential = mock(FSInputStream.class);
        BmcVectoredFSInputStream vectored = mock(BmcVectoredFSInputStream.class);
        BmcVectoredReadDelegatingFSInputStream stream =
                new BmcVectoredReadDelegatingFSInputStream(sequential, vectored);
        byte[] buffer = new byte[4];
        FileRange range = FileRange.createFileRange(100, 4);
        List<FileRange> ranges = Collections.singletonList(range);
        Consumer<ByteBuffer> release = ignored -> { };

        when(sequential.read()).thenReturn(7);
        when(sequential.read(buffer, 1, 2)).thenReturn(2);
        when(sequential.getPos()).thenReturn(3L);
        when(sequential.available()).thenReturn(17);
        when(sequential.seekToNewSource(9)).thenReturn(true);
        when(vectored.minSeekForVectorReads()).thenReturn(123);
        when(vectored.maxReadSizeForVectorReads()).thenReturn(456);
        when(vectored.getVectoredReadOperations()).thenReturn(1L);

        assertEquals(7, stream.read());
        assertEquals(2, stream.read(buffer, 1, 2));
        stream.seek(3);
        assertEquals(3, stream.getPos());
        assertEquals(17, stream.available());
        assertTrue(stream.seekToNewSource(9));

        StatsMonitorInputStream monitored = new StatsMonitorInputStream(
                stream, mock(OCIMonitorPluginHandler.class), null);
        monitored.readVectored(ranges, ByteBuffer::allocate, release);
        assertEquals(123, stream.minSeekForVectorReads());
        assertEquals(456, stream.maxReadSizeForVectorReads());
        assertEquals(1, stream.getVectoredReadOperations());
        assertTrue(stream.hasCapability(StreamCapabilities.VECTOREDIO));

        verify(vectored).readVectored(
                eq(ranges), any(IntFunction.class), eq(release));
        verify(sequential).seek(3);
    }

    @Test
    public void unbufferAndCloseReachBothDelegates() throws IOException {
        UnbufferingFSInputStream sequential = new UnbufferingFSInputStream();
        BmcVectoredFSInputStream vectored = mock(BmcVectoredFSInputStream.class);
        BmcVectoredReadDelegatingFSInputStream stream =
                new BmcVectoredReadDelegatingFSInputStream(sequential, vectored);
        when(vectored.hasCapability(StreamCapabilities.UNBUFFER)).thenReturn(true);
        assertTrue(stream.hasCapability(StreamCapabilities.UNBUFFER));

        stream.unbuffer();
        assertTrue(sequential.unbuffered);
        verify(vectored).unbuffer();

        stream.close();
        assertTrue(sequential.closed);
        verify(vectored).close();
    }

    @Test
    public void doesNotAdvertiseUnbufferForAnIncapableSequentialDelegate() {
        FSInputStream sequential = mock(FSInputStream.class);
        BmcVectoredFSInputStream vectored = mock(BmcVectoredFSInputStream.class);
        when(vectored.hasCapability(StreamCapabilities.UNBUFFER)).thenReturn(true);
        BmcVectoredReadDelegatingFSInputStream stream =
                new BmcVectoredReadDelegatingFSInputStream(sequential, vectored);
        assertFalse(stream.hasCapability(StreamCapabilities.UNBUFFER));
    }

    @Test
    public void stillStopsVectoredWorkIfSequentialUnbufferFails() {
        FSInputStream sequential = mock(FSInputStream.class,
                withSettings().extraInterfaces(CanUnbuffer.class));
        doThrow(new IllegalStateException("sequential cleanup failed"))
                .when((CanUnbuffer) sequential).unbuffer();
        BmcVectoredFSInputStream vectored = mock(BmcVectoredFSInputStream.class);
        BmcVectoredReadDelegatingFSInputStream stream =
                new BmcVectoredReadDelegatingFSInputStream(sequential, vectored);
        try {
            stream.unbuffer();
            fail("The cleanup failure must propagate");
        } catch (IllegalStateException expected) {
            assertEquals("sequential cleanup failed", expected.getMessage());
        }
        verify(vectored).unbuffer();
    }

    @Test
    public void combinesSequentialAndVectoredIOStatistics() {
        StatisticsFSInputStream sequential = new StatisticsFSInputStream();
        BmcVectoredFSInputStream vectored = mock(BmcVectoredFSInputStream.class);
        IOStatisticsStore vectoredStatistics = IOStatisticsBinding.iostatisticsStore()
                .withCounters(STREAM_READ_VECTORED_OPERATIONS)
                .build();
        vectoredStatistics.incrementCounter(STREAM_READ_VECTORED_OPERATIONS, 2);
        when(vectored.getIOStatistics()).thenReturn(vectoredStatistics);

        BmcVectoredReadDelegatingFSInputStream stream =
                new BmcVectoredReadDelegatingFSInputStream(sequential, vectored);
        IOStatistics statistics = stream.getIOStatistics();

        assertEquals(Long.valueOf(3), statistics.counters().get(STREAM_READ_OPERATIONS));
        assertEquals(Long.valueOf(2),
                statistics.counters().get(STREAM_READ_VECTORED_OPERATIONS));
    }

    private static final class UnbufferingFSInputStream extends FSInputStream
            implements org.apache.hadoop.fs.CanUnbuffer {
        private boolean unbuffered;
        private boolean closed;

        @Override
        public void unbuffer() {
            unbuffered = true;
        }

        @Override
        public void seek(long position) { }

        @Override
        public long getPos() {
            return 0;
        }

        @Override
        public boolean seekToNewSource(long targetPos) {
            return false;
        }

        @Override
        public int read() {
            return -1;
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static final class StatisticsFSInputStream extends FSInputStream
            implements org.apache.hadoop.fs.statistics.IOStatisticsSource {
        private final IOStatisticsStore statistics = IOStatisticsBinding.iostatisticsStore()
                .withCounters(STREAM_READ_OPERATIONS)
                .build();

        private StatisticsFSInputStream() {
            statistics.incrementCounter(STREAM_READ_OPERATIONS, 3);
        }

        @Override
        public IOStatistics getIOStatistics() {
            return statistics;
        }

        @Override public void seek(long position) { }
        @Override public long getPos() { return 0; }
        @Override public boolean seekToNewSource(long targetPos) { return false; }
        @Override public int read() { return -1; }
    }
}
