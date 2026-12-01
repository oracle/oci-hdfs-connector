/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.mockito.Matchers.eq;
import static org.mockito.Matchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.junit.Test;

public class StatsMonitorInputStreamTest {
    @Test
    public void supportsByteBufferReadsWhenWrappedStreamOnlySupportsByteArrays() throws Exception {
        OCIMonitorPluginHandler monitor = mock(OCIMonitorPluginHandler.class);
        when(monitor.isEnabled()).thenReturn(false);
        StatsMonitorInputStream monitored = new StatsMonitorInputStream(
                new ByteArrayOnlyInputStream(new byte[] {'0', '1', '2', '3'}), monitor, null);
        FSDataInputStream input = new FSDataInputStream(monitored);
        ByteBuffer target = ByteBuffer.allocate(4);

        assertEquals(4, input.read(target));
        assertArrayEquals(new byte[] {'0', '1', '2', '3'}, target.array());
    }

    @Test
    public void emitsEachVectoredRangePhaseMetric() {
        OCIMonitorPluginHandler monitor = mock(OCIMonitorPluginHandler.class);
        when(monitor.isEnabled()).thenReturn(true);
        StatsMonitorInputStream monitored =
                new StatsMonitorInputStream(new ByteArrayOnlyInputStream(new byte[0]), monitor, null);

        monitored.recordVectoredRangePhaseTimes(1.25d, 2.5d, 3.75d, 4.0d, null, 3, 2, 1);

        verify(monitor).recordStats(
                eq(OCIMetricKeys.VECTORED_GET_OBJECT_TIME),
                eq(1.25d), isNull(Exception.class), eq(3), eq(2), eq(1));
        verify(monitor).recordStats(
                eq(OCIMetricKeys.VECTORED_RESPONSE_READ_TIME),
                eq(2.5d), isNull(Exception.class), eq(3), eq(2), eq(1));
        verify(monitor).recordStats(
                eq(OCIMetricKeys.VECTORED_BUFFER_COPY_TIME),
                eq(3.75d), isNull(Exception.class), eq(3), eq(2), eq(1));
        verify(monitor).recordStats(
                eq(OCIMetricKeys.VECTORED_BUFFER_ALLOCATION_TIME),
                eq(4.0d), isNull(Exception.class), eq(3), eq(2), eq(1));

        monitored.recordVectoredRequestSigningTime(0.5d, null, 3, 2, 1);
        verify(monitor).recordStats(
                eq(OCIMetricKeys.VECTORED_REQUEST_SIGNING_TIME),
                eq(0.5d), isNull(Exception.class), eq(3), eq(2), eq(1));
    }

    private static final class ByteArrayOnlyInputStream extends FSInputStream {
        private final byte[] bytes;
        private int position;

        private ByteArrayOnlyInputStream(byte[] bytes) {
            this.bytes = bytes;
        }

        @Override
        public void seek(long newPosition) {
            position = (int) newPosition;
        }

        @Override
        public long getPos() {
            return position;
        }

        @Override
        public boolean seekToNewSource(long targetPosition) {
            return false;
        }

        @Override
        public int read() {
            return position == bytes.length ? -1 : bytes[position++];
        }

        @Override
        public int read(byte[] target, int offset, int length) {
            if (position == bytes.length) {
                return -1;
            }
            int count = Math.min(length, bytes.length - position);
            System.arraycopy(bytes, position, target, offset, count);
            position += count;
            return count;
        }
    }
}
