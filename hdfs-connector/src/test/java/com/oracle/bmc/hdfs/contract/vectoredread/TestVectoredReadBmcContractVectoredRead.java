/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.contract.vectoredread;

import com.oracle.bmc.hdfs.BmcConstants;
import com.oracle.bmc.hdfs.contract.BmcContract;
import com.oracle.bmc.hdfs.contract.TestBmcContractVectoredRead;
import com.oracle.bmc.hdfs.store.VectoredReadStatistics;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Vectored read contract tests using vectored read configuration.
 * Tests the {@code readVectored} API implementation with specific vectored read settings.
 */
@RunWith(Parameterized.class)
public class TestVectoredReadBmcContractVectoredRead extends TestBmcContractVectoredRead {

    private static final Logger LOG =
            LoggerFactory.getLogger(TestVectoredReadBmcContractVectoredRead.class);

    private static final int KIB = 1024;
    private static final int MIB = 1024 * KIB;
    private static final int MATRIX_FILE_LENGTH = 16 * MIB;
    private static final int LARGE_FILE_LENGTH = 64 * MIB;
    private static final int MATRIX_RANGE_LENGTH = 64 * KIB;
    private static final int LARGE_RANGE_LENGTH = MIB;
    private static final int PERFORMANCE_SAMPLE_COUNT = 3;
    private static final int PERFORMANCE_RANGE_COUNT = 16;
    private static final int PERFORMANCE_RANGE_TIMEOUT_MINUTES = 5;

    private static final long[] DISJOINT_RANGE_OFFSETS =
            createOffsets(PERFORMANCE_RANGE_COUNT, 768 * KIB);
    private static final long[] NEARBY_RANGE_OFFSETS =
            createOffsets(PERFORMANCE_RANGE_COUNT, 80 * KIB);
    private static final long[] LARGE_FILE_RANGE_OFFSETS =
            createOffsets(PERFORMANCE_RANGE_COUNT, 4 * MIB);

    private static final int[] ACTIVE_RANGE_READ_VALUES = {1, 4, 2, 8};
    private static final int[] MIN_SEEK_VALUES = {0, 128 * KIB, 16 * KIB, 512 * KIB};
    private static final int[] MAX_MERGED_SIZE_VALUES = {
            128 * KIB, 2 * MIB, 512 * KIB, 8 * MIB
    };

    private final String bufferType;

    @Parameterized.Parameters(name = "bufferType={0}")
    public static List<String> params() {
        return TestBmcContractVectoredRead.params();
    }

    public TestVectoredReadBmcContractVectoredRead(String bufferType) {
        super(bufferType);
        this.bufferType = bufferType;
    }

    /**
     * The live performance contracts execute several warmed and timed profiles
     * in a single test method. Allow enough time for a loaded Object Storage
     * endpoint while retaining a finite guard against a stalled read.
     */
    @Override
    protected int getTestTimeoutMillis() {
        return 15 * 60 * 1000;
    }

    @Override
    protected AbstractFSContract createContract(final Configuration conf) {
        return new BmcContract.VectoredRead(conf);
    }

    /**
     * Live OCI performance matrix for every public vectored-read tuning
     * property. Each profile is warmed once, measured three times, and checked
     * for byte correctness. Only endpoint trends are gated because intermediate
     * values can legitimately overlap under service-side latency variation.
     */
    @Test
    public void testLiveVectoredReadPropertyPerformanceMatrix() throws Exception {
        runPerformanceTestsOnce();
        byte[] data = createPerformanceData(MATRIX_FILE_LENGTH);
        Path file = path("vectored-read-property-performance-matrix.bin");
        ContractTestUtils.createFile(getFileSystem(), file, true, data);

        try {
            Map<Integer, PerformanceResult> activeRangeResults = new LinkedHashMap<>();
            for (int activeRangeReads : ACTIVE_RANGE_READ_VALUES) {
                PerformanceResult result = benchmarkProfile(
                        "active-range-reads", file, data, DISJOINT_RANGE_OFFSETS,
                        MATRIX_RANGE_LENGTH, 0, 2 * MIB, activeRangeReads);
                activeRangeResults.put(activeRangeReads, result);
                logResult(result);
            }

            Map<Integer, PerformanceResult> minSeekResults = new LinkedHashMap<>();
            for (int minSeek : MIN_SEEK_VALUES) {
                PerformanceResult result = benchmarkProfile(
                        "minimum-seek", file, data, NEARBY_RANGE_OFFSETS,
                        MATRIX_RANGE_LENGTH, minSeek, 2 * MIB, 4);
                minSeekResults.put(minSeek, result);
                logResult(result);
            }

            Map<Integer, PerformanceResult> maxMergedResults = new LinkedHashMap<>();
            for (int maxMergedSize : MAX_MERGED_SIZE_VALUES) {
                PerformanceResult result = benchmarkProfile(
                        "maximum-merged-size", file, data, NEARBY_RANGE_OFFSETS,
                        MATRIX_RANGE_LENGTH, 128 * KIB, maxMergedSize, 4);
                maxMergedResults.put(maxMergedSize, result);
                logResult(result);
            }

            assertEquals(PERFORMANCE_RANGE_COUNT,
                    activeRangeResults.get(1).plannedGetCalls);
            assertEquals(PERFORMANCE_RANGE_COUNT,
                    activeRangeResults.get(8).plannedGetCalls);
            assertNoDownloadAmplification(activeRangeResults.get(1));
            assertNoDownloadAmplification(activeRangeResults.get(8));
            assertSpeedupAtLeast(
                    "active range reads 1 -> 8",
                    activeRangeResults.get(1), activeRangeResults.get(8), 1.25);

            assertEquals(PERFORMANCE_RANGE_COUNT,
                    minSeekResults.get(0).plannedGetCalls);
            assertEquals(PERFORMANCE_RANGE_COUNT,
                    minSeekResults.get(16 * KIB).plannedGetCalls);
            assertEquals(1, minSeekResults.get(128 * KIB).plannedGetCalls);
            assertEquals(1, minSeekResults.get(512 * KIB).plannedGetCalls);
            assertEquals(0, minSeekResults.get(0).bytesDiscarded);
            assertEquals(0, minSeekResults.get(16 * KIB).bytesDiscarded);
            assertEquals(15L * 16 * KIB,
                    minSeekResults.get(128 * KIB).bytesDiscarded);
            assertEquals(15L * 16 * KIB,
                    minSeekResults.get(512 * KIB).bytesDiscarded);
            assertSpeedupAtLeast(
                    "minimum seek 0 -> 128 KiB",
                    minSeekResults.get(0), minSeekResults.get(128 * KIB), 1.10);

            assertEquals(PERFORMANCE_RANGE_COUNT,
                    maxMergedResults.get(128 * KIB).plannedGetCalls);
            assertEquals(3, maxMergedResults.get(512 * KIB).plannedGetCalls);
            assertEquals(1, maxMergedResults.get(2 * MIB).plannedGetCalls);
            assertEquals(1, maxMergedResults.get(8 * MIB).plannedGetCalls);
            assertEquals(0, maxMergedResults.get(128 * KIB).bytesDiscarded);
            assertEquals(13L * 16 * KIB,
                    maxMergedResults.get(512 * KIB).bytesDiscarded);
            assertEquals(15L * 16 * KIB,
                    maxMergedResults.get(2 * MIB).bytesDiscarded);
            assertEquals(15L * 16 * KIB,
                    maxMergedResults.get(8 * MIB).bytesDiscarded);
            assertSpeedupAtLeast(
                    "maximum merged size 128 KiB -> 2 MiB",
                    maxMergedResults.get(128 * KIB), maxMergedResults.get(2 * MIB), 1.10);
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    /**
     * Large-object scaling canary: read sixteen 1 MiB ranges distributed over
     * a 64 MiB OCI object and compare serial versus eight-way range execution.
     */
    @Test
    public void testLargeObjectVectoredReadParallelScaling() throws Exception {
        runPerformanceTestsOnce();
        byte[] data = createPerformanceData(LARGE_FILE_LENGTH);
        Path file = path("vectored-read-large-object-performance.bin");
        ContractTestUtils.createFile(getFileSystem(), file, true, data);

        try {
            PerformanceResult serial = benchmarkProfile(
                    "large-object-active-range-reads", file, data,
                    LARGE_FILE_RANGE_OFFSETS, LARGE_RANGE_LENGTH,
                    0, 2 * MIB, 1);
            PerformanceResult parallel = benchmarkProfile(
                    "large-object-active-range-reads", file, data,
                    LARGE_FILE_RANGE_OFFSETS, LARGE_RANGE_LENGTH,
                    0, 2 * MIB, 8);
            logResult(serial);
            logResult(parallel);

            assertEquals(PERFORMANCE_RANGE_COUNT, serial.plannedGetCalls);
            assertEquals(PERFORMANCE_RANGE_COUNT, parallel.plannedGetCalls);
            assertEquals(serial.requestedBytes, serial.downloadedBytes);
            assertEquals(parallel.requestedBytes, parallel.downloadedBytes);
            assertSpeedupAtLeast(
                    "large-object active range reads 1 -> 8",
                    serial, parallel, 1.25);
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    /**
     * Verify that every built-in sequential stream policy still exposes the
     * connector's native vectored implementation and that a positioned
     * vectored call does not alter the sequential cursor.
     */
    @Test
    public void testNativeVectoredReadAcrossBuiltInStreamModes() throws Exception {
        runPerformanceTestsOnce();
        byte[] data = createPerformanceData(MIB);
        Path file = path("vectored-read-built-in-mode-matrix.bin");
        ContractTestUtils.createFile(getFileSystem(), file, true, data);

        Map<String, Configuration> modes = new LinkedHashMap<>();
        modes.put("direct", streamModeConfiguration(false, false, 1));
        modes.put("in-memory", streamModeConfiguration(true, false, 1));
        modes.put("read-ahead", streamModeConfiguration(false, true, 1));
        modes.put("parallel-read-ahead", streamModeConfiguration(false, true, 4));

        try {
            for (Map.Entry<String, Configuration> mode : modes.entrySet()) {
                try (FileSystem fileSystem = FileSystem.newInstance(
                        getFileSystem().getUri(), mode.getValue());
                     FSDataInputStream stream = fileSystem.open(file)) {
                    assertTrue(
                            mode.getKey() + " did not advertise native vectored IO",
                            stream.hasCapability(StreamCapabilities.VECTOREDIO));
                    assertTrue(
                            mode.getKey() + " did not expose vectored statistics",
                            stream.getWrappedStream() instanceof VectoredReadStatistics);

                    assertEquals(data[0] & 0xff, stream.read());
                    assertEquals(1, stream.getPos());

                    List<FileRange> ranges = Arrays.asList(
                            FileRange.createFileRange(128 * KIB, 4096),
                            FileRange.createFileRange(768 * KIB, 4096));
                    stream.readVectored(ranges, ByteBuffer::allocate);
                    for (FileRange range : ranges) {
                        ByteBuffer buffer = range.getData().get(30, TimeUnit.SECONDS);
                        byte[] actual = new byte[buffer.remaining()];
                        buffer.get(actual);
                        int offset = (int) range.getOffset();
                        assertArrayEquals(
                                mode.getKey(),
                                Arrays.copyOfRange(data, offset, offset + range.getLength()),
                                actual);
                    }

                    assertEquals(
                            mode.getKey() + " vectored read changed sequential position",
                            1, stream.getPos());
                    assertEquals(data[1] & 0xff, stream.read());
                    VectoredReadStatistics statistics =
                            (VectoredReadStatistics) stream.getWrappedStream();
                    assertEquals(1, statistics.getVectoredReadOperations());
                    assertEquals(2, statistics.getVectoredRangesRequested());
                }
            }
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    private Configuration streamModeConfiguration(
            boolean inMemory, boolean readAhead, int readAheadBlockCount) {
        Configuration conf = new Configuration(getFileSystem().getConf());
        conf.setBoolean(BmcConstants.IN_MEMORY_READ_BUFFER_KEY, inMemory);
        conf.setBoolean(BmcConstants.READ_AHEAD_KEY, readAhead);
        conf.setInt(BmcConstants.READ_AHEAD_BLOCK_COUNT_KEY, readAheadBlockCount);
        conf.setInt(BmcConstants.READ_AHEAD_BLOCK_SIZE_KEY, 64 * KIB);
        return conf;
    }

    private void runPerformanceTestsOnce() {
        Assume.assumeTrue(
                "Performance tests run once with the array allocator",
                "array".equals(bufferType));
    }

    private PerformanceResult benchmarkProfile(
            String scenario,
            Path file,
            byte[] expectedData,
            long[] offsets,
            int rangeLength,
            int minSeek,
            int maxMergedSize,
            int activeRangeReads) throws Exception {
        try (FileSystem fileSystem = createPerformanceFileSystem(
                minSeek, maxMergedSize, activeRangeReads)) {
            // Establish connections and populate the allocator pool before timing.
            measureVectoredRead(
                    fileSystem, file, expectedData, offsets, rangeLength,
                    minSeek, maxMergedSize);

            long[] samples = new long[PERFORMANCE_SAMPLE_COUNT];
            Measurement representative = null;
            for (int sample = 0; sample < PERFORMANCE_SAMPLE_COUNT; sample++) {
                Measurement measurement = measureVectoredRead(
                        fileSystem, file, expectedData, offsets, rangeLength,
                        minSeek, maxMergedSize);
                samples[sample] = measurement.elapsedNanos;
                if (representative == null) {
                    representative = measurement;
                } else {
                    assertEquals(representative.operations, measurement.operations);
                    assertEquals(representative.rangesRequested, measurement.rangesRequested);
                    assertEquals(representative.rangesMerged, measurement.rangesMerged);
                    assertEquals(representative.bytesDiscarded, measurement.bytesDiscarded);
                    assertEquals(representative.responseBytesRead, measurement.responseBytesRead);
                }
            }

            return new PerformanceResult(
                    scenario,
                    MATRIX_FILE_LENGTH == expectedData.length
                            ? "matrix-16MiB" : "large-64MiB",
                    expectedData.length,
                    offsets.length,
                    rangeLength,
                    minSeek,
                    maxMergedSize,
                    activeRangeReads,
                    samples,
                    representative);
        }
    }

    private FileSystem createPerformanceFileSystem(
            int minSeek,
            int maxMergedSize,
            int activeRangeReads) throws Exception {
        Configuration conf = new Configuration(getFileSystem().getConf());
        conf.setInt(BmcConstants.VECTORED_READ_MIN_SEEK_SIZE_KEY, minSeek);
        conf.setInt(BmcConstants.VECTORED_READ_MAX_MERGED_SIZE_KEY, maxMergedSize);
        conf.setInt(BmcConstants.VECTORED_READ_ACTIVE_RANGE_READS_KEY, activeRangeReads);
        // Performance counters must reflect live Object Storage traffic, not
        // reads satisfied from the connector's optional payload cache.
        conf.setBoolean(BmcConstants.OBJECT_PAYLOAD_CACHING_ENABLED_KEY, false);
        return FileSystem.newInstance(getFileSystem().getUri(), conf);
    }

    private Measurement measureVectoredRead(
            FileSystem fileSystem,
            Path file,
            byte[] expectedData,
            long[] offsets,
            int rangeLength,
            int expectedMinSeek,
            int expectedMaxMergedSize) throws Exception {
        List<FileRange> ranges = new ArrayList<>(offsets.length);
        for (long offset : offsets) {
            ranges.add(FileRange.createFileRange(offset, rangeLength));
        }

        List<ByteBuffer> completedBuffers = new ArrayList<>(ranges.size());
        long elapsed;
        long operations;
        long rangesRequested;
        long rangesMerged;
        long bytesDiscarded;
        long wireGetRequests;
        long responseBytesRead;
        try (FSDataInputStream stream = fileSystem.open(file)) {
            assertEquals(expectedMinSeek, stream.minSeekForVectorReads());
            assertEquals(expectedMaxMergedSize, stream.maxReadSizeForVectorReads());
            assertTrue(
                    "Configured stream did not advertise vectored IO",
                    stream.hasCapability(StreamCapabilities.VECTOREDIO));
            assertTrue(
                    "Expected wrapped stream to expose vectored statistics",
                    stream.getWrappedStream() instanceof VectoredReadStatistics);
            VectoredReadStatistics statistics =
                    (VectoredReadStatistics) stream.getWrappedStream();

            long started = System.nanoTime();
            stream.readVectored(ranges, getAllocate(), this::release);
            for (FileRange range : ranges) {
                completedBuffers.add(range.getData().get(
                        PERFORMANCE_RANGE_TIMEOUT_MINUTES, TimeUnit.MINUTES));
            }
            elapsed = System.nanoTime() - started;

            operations = statistics.getVectoredReadOperations();
            rangesRequested = statistics.getVectoredRangesRequested();
            rangesMerged = statistics.getVectoredRangesMerged();
            bytesDiscarded = statistics.getVectoredBytesDiscarded();
            wireGetRequests = statistics.getVectoredGetRequests();
            responseBytesRead = statistics.getVectoredBytesRead();
        }

        try {
            for (int i = 0; i < ranges.size(); i++) {
                FileRange range = ranges.get(i);
                ByteBuffer buffer = completedBuffers.get(i);
                byte[] actual = new byte[buffer.remaining()];
                buffer.get(actual);
                int offset = (int) range.getOffset();
                assertArrayEquals(
                        Arrays.copyOfRange(expectedData, offset,
                                offset + range.getLength()),
                        actual);
            }
        } finally {
            for (ByteBuffer buffer : completedBuffers) {
                release(buffer);
            }
        }

        return new Measurement(
                elapsed, operations, rangesRequested, rangesMerged, bytesDiscarded,
                wireGetRequests, responseBytesRead);
    }

    private static void assertNoDownloadAmplification(PerformanceResult result) {
        assertEquals(0, result.bytesDiscarded);
        assertEquals(result.requestedBytes, result.downloadedBytes);
    }

    private static void assertSpeedupAtLeast(
            String comparison,
            PerformanceResult baseline,
            PerformanceResult optimized,
            double minimumSpeedup) {
        double speedup = (double) baseline.medianNanos / optimized.medianNanos;
        LOG.info(
                "VECTORED_READ_LIVE_PERF_COMPARISON comparison={} baselineMedianMs={} "
                        + "optimizedMedianMs={} speedup={} minimumRequiredSpeedup={}",
                comparison,
                nanosToMillis(baseline.medianNanos),
                nanosToMillis(optimized.medianNanos),
                speedup,
                minimumSpeedup);
        assertTrue(
                comparison + " expected at least " + minimumSpeedup
                        + "x median speedup, measured " + speedup
                        + "x (baseline=" + nanosToMillis(baseline.medianNanos)
                        + "ms, optimized=" + nanosToMillis(optimized.medianNanos) + "ms)",
                speedup >= minimumSpeedup);
    }

    private static void logResult(PerformanceResult result) {
        LOG.info(String.format(Locale.ROOT,
                "VECTORED_READ_LIVE_PERF {\"scenario\":\"%s\","
                        + "\"objectProfile\":\"%s\",\"fileBytes\":%d,"
                        + "\"rangeCount\":%d,\"rangeLength\":%d,"
                        + "\"minSeek\":%d,\"maxMergedSize\":%d,"
                        + "\"activeRangeReads\":%d,\"samplesNanos\":%s,"
                        + "\"medianMs\":%.3f,\"usefulMiBps\":%.3f,"
                        + "\"requestedBytes\":%d,\"downloadedBytes\":%d,"
                        + "\"downloadAmplification\":%.3f,"
                        + "\"operations\":%d,\"rangesRequested\":%d,"
                        + "\"plannedGetCalls\":%d,\"wireGetRequests\":%d,"
                        + "\"rangesMerged\":%d,"
                        + "\"bytesDiscarded\":%d}",
                result.scenario,
                result.objectProfile,
                result.fileBytes,
                result.rangeCount,
                result.rangeLength,
                result.minSeek,
                result.maxMergedSize,
                result.activeRangeReads,
                Arrays.toString(result.samplesNanos),
                nanosToMillis(result.medianNanos),
                throughputMiBPerSecond(result.requestedBytes, result.medianNanos),
                result.requestedBytes,
                result.downloadedBytes,
                (double) result.downloadedBytes / result.requestedBytes,
                result.operations,
                result.rangesRequested,
                result.plannedGetCalls,
                result.wireGetRequests,
                result.rangesMerged,
                result.bytesDiscarded));
    }

    private static byte[] createPerformanceData(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i & 0xff);
        }
        return data;
    }

    private static long[] createOffsets(int count, int stride) {
        long[] offsets = new long[count];
        for (int i = 0; i < offsets.length; i++) {
            offsets[i] = (long) i * stride;
        }
        return offsets;
    }

    private static long median(long[] samples) {
        long[] sorted = samples.clone();
        Arrays.sort(sorted);
        return sorted[sorted.length / 2];
    }

    private static double nanosToMillis(long nanos) {
        return nanos / 1_000_000.0;
    }

    private static double throughputMiBPerSecond(long bytes, long nanos) {
        return (bytes / (1024.0 * 1024.0)) / (nanos / 1_000_000_000.0);
    }

    private static final class Measurement {
        private final long elapsedNanos;
        private final long operations;
        private final long rangesRequested;
        private final long rangesMerged;
        private final long bytesDiscarded;
        private final long wireGetRequests;
        private final long responseBytesRead;

        private Measurement(
                long elapsedNanos,
                long operations,
                long rangesRequested,
                long rangesMerged,
                long bytesDiscarded,
                long wireGetRequests,
                long responseBytesRead) {
            this.elapsedNanos = elapsedNanos;
            this.operations = operations;
            this.rangesRequested = rangesRequested;
            this.rangesMerged = rangesMerged;
            this.bytesDiscarded = bytesDiscarded;
            this.wireGetRequests = wireGetRequests;
            this.responseBytesRead = responseBytesRead;
        }
    }

    private static final class PerformanceResult {
        private final String scenario;
        private final String objectProfile;
        private final int fileBytes;
        private final int rangeCount;
        private final int rangeLength;
        private final int minSeek;
        private final int maxMergedSize;
        private final int activeRangeReads;
        private final long[] samplesNanos;
        private final long medianNanos;
        private final long requestedBytes;
        private final long downloadedBytes;
        private final long operations;
        private final long rangesRequested;
        private final long plannedGetCalls;
        private final long wireGetRequests;
        private final long rangesMerged;
        private final long bytesDiscarded;

        private PerformanceResult(
                String scenario,
                String objectProfile,
                int fileBytes,
                int rangeCount,
                int rangeLength,
                int minSeek,
                int maxMergedSize,
                int activeRangeReads,
                long[] samplesNanos,
                Measurement measurement) {
            this.scenario = scenario;
            this.objectProfile = objectProfile;
            this.fileBytes = fileBytes;
            this.rangeCount = rangeCount;
            this.rangeLength = rangeLength;
            this.minSeek = minSeek;
            this.maxMergedSize = maxMergedSize;
            this.activeRangeReads = activeRangeReads;
            this.samplesNanos = samplesNanos.clone();
            this.medianNanos = median(samplesNanos);
            this.requestedBytes = (long) rangeCount * rangeLength;
            this.bytesDiscarded = measurement.bytesDiscarded;
            this.downloadedBytes = measurement.responseBytesRead;
            this.operations = measurement.operations;
            this.rangesRequested = measurement.rangesRequested;
            this.rangesMerged = measurement.rangesMerged;
            this.plannedGetCalls = rangesRequested - rangesMerged;
            this.wireGetRequests = measurement.wireGetRequests;
            assertEquals(1, operations);
            assertEquals(rangeCount, rangesRequested);
            assertTrue("Wire GET attempts cannot be below the physical read plan",
                    wireGetRequests >= plannedGetCalls);
            assertEquals(requestedBytes + bytesDiscarded, downloadedBytes);
        }
    }
}
