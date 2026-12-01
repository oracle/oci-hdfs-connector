/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import com.oracle.bmc.hdfs.store.BmcPropertyAccessor;
import com.oracle.bmc.hdfs.store.VectoredReadStatistics;
import org.apache.hadoop.fs.CanUnbuffer;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.StreamCapabilities;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.modules.junit4.PowerMockRunner;

import java.nio.ByteBuffer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.*;
import static org.mockito.Mockito.mock;

@RunWith(PowerMockRunner.class)
public class StatsMonitorStreamsTest {

    // Simple in-memory FSInputStream used by the input-stream test
    static class DummyFSIS extends FSInputStream {
        private final byte[] data;
        private int pos = 0;
        DummyFSIS(byte[] data) { this.data = data; }
        @Override public void seek(long l) { pos = (int) l; }
        @Override public long getPos() { return pos; }
        @Override public boolean seekToNewSource(long l) { pos = (int) l; return true; }
        @Override public int read() { return (pos < data.length) ? (data[pos++] & 0xFF) : -1; }
        @Override public int read(byte[] b, int off, int len) {
            if (pos >= data.length) return -1;
            int n = Math.min(len, data.length - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
        @Override public void close() {}
        @Override public int available() { return Math.max(0, data.length - pos); }
    }

    static class DummyVectoredFSIS extends DummyFSIS
            implements CanUnbuffer, StreamCapabilities, VectoredReadStatistics {
        private boolean vectoredReadInvoked = false;
        private boolean threeArgumentVectoredReadInvoked = false;
        private boolean releaseInvoked = false;
        private boolean unbufferInvoked = false;

        DummyVectoredFSIS(byte[] data) {
            super(data);
        }

        @Override
        public int minSeekForVectorReads() {
            return 1234;
        }

        @Override
        public int maxReadSizeForVectorReads() {
            return 5678;
        }

        @Override
        public void readVectored(
                List<? extends FileRange> ranges,
                java.util.function.IntFunction<ByteBuffer> allocate) throws IOException {
            readVectored(ranges, allocate, buffer -> { });
        }

        @Override
        public void readVectored(
                List<? extends FileRange> ranges,
                java.util.function.IntFunction<ByteBuffer> allocate,
                java.util.function.Consumer<ByteBuffer> release) {
            vectoredReadInvoked = true;
            threeArgumentVectoredReadInvoked = true;
            for (FileRange range : ranges) {
                ByteBuffer buffer = allocate.apply(range.getLength());
                for (int i = 0; i < range.getLength(); i++) {
                    buffer.put((byte) ('A' + i));
                }
                buffer.flip();
                range.setData(CompletableFuture.completedFuture(buffer));
            }
            releaseInvoked = false;
        }

        @Override
        public void unbuffer() {
            unbufferInvoked = true;
        }

        @Override
        public boolean hasCapability(String capability) {
            return StreamCapabilities.VECTOREDIO.equals(capability)
                    || StreamCapabilities.UNBUFFER.equals(capability);
        }

        @Override public long getVectoredReadOperations() { return vectoredReadInvoked ? 1 : 0; }
        @Override public long getVectoredRangesRequested() { return vectoredReadInvoked ? 1 : 0; }
        @Override public long getVectoredRangesMerged() { return 0; }
        @Override public long getVectoredBytesDiscarded() { return 0; }
        @Override public long getVectoredGetRequests() { return vectoredReadInvoked ? 1 : 0; }
        @Override public long getVectoredBytesRead() { return vectoredReadInvoked ? 3 : 0; }
        @Override public long getChangeDetectionViolations() { return 0; }
        @Override public long getVectoredReadExceptions() { return 0; }
    }

    @Test
    public void wrapsFsInputStreamAndEmitsMetrics() throws IOException, InterruptedException {
        byte[] payload = "hello world".getBytes();
        FSInputStream src = new DummyFSIS(payload);

        SpyPlugin plugin = new SpyPlugin(mock(BmcPropertyAccessor.class), "bucketA", "grp", "ns");
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(true);
        handler.setBucketName("bucketA");
        handler.setListOfPlugins(Collections.singletonList(plugin));
        handler.setMaxBacklogBeforeDrop(100);
        handler.init();

        RetryMetricsCollector collector = new RetryMetricsCollector("READ", 60L, 10L);
        StatsMonitorInputStream wrapped = new StatsMonitorInputStream(src, handler, collector);

        assertEquals(payload.length, wrapped.available());
        byte[] buf = new byte[5];
        int n1 = wrapped.read(buf);
        assertEquals(5, n1);
        assertEquals('h', buf[0]);

        int n2 = wrapped.read(buf, 0, buf.length);
        assertTrue(n2 > 0);

        wrapped.seek(0);
        assertEquals(0, wrapped.getPos());
        assertTrue(wrapped.seekToNewSource(1));

        wrapped.close(); // should emit and not throw

        // async fan-out: wait briefly for at least one metric to be accepted
        long deadline = System.currentTimeMillis() + 2000;
        while (plugin.accepted.size() == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue("expected at least one emitted metric", plugin.accepted.size() > 0);
    }

    @Test
    public void writesFlushesClosesAndEmits() throws IOException, InterruptedException {
        ByteArrayOutputStream sink = new ByteArrayOutputStream();

        SpyPlugin plugin = new SpyPlugin(mock(BmcPropertyAccessor.class), "bucketA", "grp", "ns");
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(true);
        handler.setBucketName("bucketA");
        handler.setListOfPlugins(Collections.singletonList(plugin));
        handler.setMaxBacklogBeforeDrop(100);
        handler.init();

        RetryMetricsCollector collector = new RetryMetricsCollector("WRITE", 60L, 10L);
        StatsMonitorOutputStream out = new StatsMonitorOutputStream(sink, handler, collector);

        out.write('A');
        out.write("BCDEF".getBytes());
        out.write("0123456789".getBytes(), 2, 4); // "2345"
        out.flush();
        out.close(); // idempotent

        String s = new String(sink.toByteArray());
        assertEquals("ABCDEF2345", s);

        // async fan-out: wait briefly for at least one metric to be accepted
        long deadline = System.currentTimeMillis() + 2000;
        while (plugin.accepted.size() == 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue("expected at least one emitted metric", plugin.accepted.size() > 0);
    }

    @Test
    public void delegatesVectoredReadCapabilitiesAndUnbuffer() throws Exception {
        DummyVectoredFSIS src = new DummyVectoredFSIS("abcdef".getBytes());
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(false);
        RetryMetricsCollector collector = new RetryMetricsCollector("READ", 60L, 10L);
        StatsMonitorInputStream wrapped = new StatsMonitorInputStream(src, handler, collector);
        FSDataInputStream in = new FSDataInputStream(wrapped);

        List<FileRange> ranges = new ArrayList<>();
        ranges.add(FileRange.createFileRange(0, 3));

        in.readVectored(ranges, ByteBuffer::allocate);

        ByteBuffer result = ranges.get(0).getData().get();
        assertEquals(3, result.remaining());
        assertEquals('A', result.get());
        assertEquals('B', result.get());
        assertEquals('C', result.get());
        assertTrue(src.vectoredReadInvoked);
        assertEquals(1234, in.minSeekForVectorReads());
        assertEquals(5678, in.maxReadSizeForVectorReads());
        assertTrue(in.hasCapability(StreamCapabilities.VECTOREDIO));
        VectoredReadStatistics stats =
                (VectoredReadStatistics) in.getWrappedStream();
        assertEquals(1, stats.getVectoredReadOperations());
        assertEquals(1, stats.getVectoredRangesRequested());
        assertEquals(0, stats.getVectoredRangesMerged());
        assertEquals(0, stats.getVectoredBytesDiscarded());
        assertEquals(1, stats.getVectoredGetRequests());
        assertEquals(3, stats.getVectoredBytesRead());
        assertEquals(0, stats.getChangeDetectionViolations());
        assertEquals(0, stats.getVectoredReadExceptions());

        in.unbuffer();
        assertTrue(src.unbufferInvoked);
        assertFalse(src.releaseInvoked);
    }

    @Test
    public void emitsVectoredCounterSnapshotOnClose() throws Exception {
        DummyVectoredFSIS src = new DummyVectoredFSIS("abcdef".getBytes());
        SpyPlugin plugin = new SpyPlugin(mock(BmcPropertyAccessor.class), "bucketA", "grp", "ns");
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(true);
        handler.setBucketName("bucketA");
        handler.setListOfPlugins(Collections.singletonList(plugin));
        handler.setMaxBacklogBeforeDrop(100);
        handler.init();

        StatsMonitorInputStream wrapped = new StatsMonitorInputStream(
                src, handler, new RetryMetricsCollector("READ", 60L, 10L));
        List<FileRange> ranges = Collections.singletonList(FileRange.createFileRange(0, 3));
        wrapped.readVectored(ranges, ByteBuffer::allocate);
        ranges.get(0).getData().get();
        wrapped.close();

        long deadline = System.currentTimeMillis() + 2000;
        OCIMetricWithVectoredReadCounts metric = null;
        while (metric == null && System.currentTimeMillis() < deadline) {
            for (OCIMetric accepted : plugin.accepted) {
                if (accepted instanceof OCIMetricWithVectoredReadCounts) {
                    metric = (OCIMetricWithVectoredReadCounts) accepted;
                    break;
                }
            }
            if (metric == null) {
                Thread.sleep(10);
            }
        }

        assertNotNull("expected vectored counter metric", metric);
        assertEquals(1, metric.getOperations());
        assertEquals(1, metric.getRangesRequested());
    }

    @Test
    public void delegatesThreeArgumentVectoredReadDirectly() throws Exception {
        DummyVectoredFSIS src = new DummyVectoredFSIS("abcdef".getBytes());
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(false);
        StatsMonitorInputStream wrapped = new StatsMonitorInputStream(
                src, handler, new RetryMetricsCollector("READ", 60L, 10L));
        List<FileRange> ranges = Collections.singletonList(FileRange.createFileRange(0, 3));

        wrapped.readVectored(ranges, ByteBuffer::allocate, buffer -> { });

        assertEquals(3, ranges.get(0).getData().get().remaining());
        assertTrue(src.threeArgumentVectoredReadInvoked);
    }
}
