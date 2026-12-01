/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.contract;

import com.oracle.bmc.hdfs.IntegrationTestCategory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathIOException;
import org.apache.hadoop.fs.contract.AbstractContractVectoredReadTest;
import org.apache.hadoop.fs.contract.AbstractFSContract;
import org.apache.hadoop.fs.contract.ContractTestUtils;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.hadoop.util.wrapped.io.VectorIoBridge;
import org.apache.parquet.io.ParquetFileRange;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.Assume;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Contract test for vectored read functionality using OCI Object Storage.
 * Tests the {@code readVectored} API implementation in BmcVectoredFSInputStream.
 */
@Category({IntegrationTestCategory.class})
@RunWith(Parameterized.class)
public class TestBmcContractVectoredRead extends AbstractContractVectoredReadTest {

    private final String bufferType;

    @Parameterized.Parameters(name = "bufferType={0}")
    public static List<String> params() {
        return AbstractContractVectoredReadTest.params();
    }

    public TestBmcContractVectoredRead(String bufferType) {
        super(bufferType);
        this.bufferType = bufferType;
    }

    @Override
    protected AbstractFSContract createContract(final Configuration conf) {
        return new BmcContract.VectoredRead(conf);
    }

    /**
     * Parquet 1.14 canary: exercise its VectorIoBridge all the way through
     * FSDataInputStream into the OCI connector and verify returned bytes.
     */
    @Test
    public void testParquet114VectorIoBridgeCanary() throws Exception {
        final int fileLength = 512 * 1024;
        byte[] data = new byte[fileLength];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i & 0xff);
        }

        Path file = path("parquet-1.14-vectored-canary.bin");
        ContractTestUtils.createFile(getFileSystem(), file, true, data);

        HeapByteBufferAllocator allocator = HeapByteBufferAllocator.getInstance();
        long callsBefore = VectorIoBridge.instance().getVectorReads();
        List<ParquetFileRange> ranges = Arrays.asList(
                new ParquetFileRange(0, 4096),
                new ParquetFileRange(200 * 1024, 4096),
                new ParquetFileRange(400 * 1024, 4096));

        try (SeekableInputStream stream =
                     HadoopInputFile.fromPath(file, getFileSystem().getConf()).newStream()) {
            assertTrue("Parquet did not detect Hadoop vectored IO",
                    stream.readVectoredAvailable(allocator));
            stream.readVectored(ranges, allocator);

            for (ParquetFileRange range : ranges) {
                ByteBuffer buffer = range.getDataReadFuture().get(30, TimeUnit.SECONDS);
                byte[] actual = new byte[buffer.remaining()];
                buffer.get(actual);
                byte[] expected = Arrays.copyOfRange(
                        data, (int) range.getOffset(),
                        (int) range.getOffset() + range.getLength());
                assertArrayEquals(expected, actual);
            }
        } finally {
            getFileSystem().delete(file, false);
        }

        assertEquals(callsBefore + 1, VectorIoBridge.instance().getVectorReads());
    }

    /**
     * Real Parquet workload: write multiple row groups to OCI, project two
     * non-adjacent columns, and verify that Parquet 1.14 selects Hadoop
     * vectored IO while materializing every row correctly.
     */
    @Test
    public void testParquet114FileReaderUsesVectoredIo() throws Exception {
        Assume.assumeTrue(
                "Parquet disables vectored IO for direct allocators (HADOOP-19101)",
                "array".equals(bufferType));

        final int rowCount = 8192;
        final MessageType schema = MessageTypeParser.parseMessageType(
                "message oci_vectored { "
                        + "required int64 id; "
                        + "required binary skipped_a (UTF8); "
                        + "required binary skipped_b (UTF8); "
                        + "required binary payload (UTF8); }");
        final MessageType projection = MessageTypeParser.parseMessageType(
                "message oci_vectored { "
                        + "required int64 id; "
                        + "required binary payload (UTF8); }");
        final SimpleGroupFactory groups = new SimpleGroupFactory(schema);
        final Path file = path("parquet-1.14-real-vectored-workload.parquet");
        final Configuration parquetConf = new Configuration(getFileSystem().getConf());

        try {
            try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(file)
                    .withConf(parquetConf)
                    .withType(schema)
                    .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                    .withRowGroupSize(256 * 1024)
                    .withPageSize(64 * 1024)
                    .withDictionaryEncoding(false)
                    .build()) {
                for (int row = 0; row < rowCount; row++) {
                    writer.write(groups.newGroup()
                            .append("id", (long) row)
                            .append("skipped_a", parquetValue("skip-a", row))
                            .append("skipped_b", parquetValue("skip-b", row))
                            .append("payload", parquetValue("payload", row)));
                }
            }

            parquetConf.setBoolean(ParquetInputFormat.HADOOP_VECTORED_IO_ENABLED, true);
            parquetConf.set(GroupReadSupport.PARQUET_READ_SCHEMA, projection.toString());
            long callsBefore = VectorIoBridge.instance().getVectorReads();
            int rowsRead = 0;
            try (ParquetReader<Group> reader = ParquetReader
                    .builder(new GroupReadSupport(), file)
                    .withConf(parquetConf)
                    .build()) {
                Group row;
                while ((row = reader.read()) != null) {
                    assertEquals(rowsRead, row.getLong("id", 0));
                    assertEquals(parquetValue("payload", rowsRead),
                            row.getString("payload", 0));
                    rowsRead++;
                }
            }

            assertEquals(rowCount, rowsRead);
            assertTrue(
                    "ParquetFileReader did not invoke Hadoop vectored IO",
                    VectorIoBridge.instance().getVectorReads() > callsBefore);
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    /**
     * Live OCI change-detection contract: opening a stream captures the object's HEAD ETag. If
     * the object is overwritten before the first ranged GET, Object Storage must reject that GET
     * through If-Match rather than allowing a vectored result from the replacement object.
     */
    @Test
    public void testOpenStreamRejectsObjectOverwrittenBeforeVectoredGet() throws Exception {
        Path file = path("vectored-open-version-pinning.bin");
        byte[] original = new byte[16 * 1024];
        byte[] replacement = new byte[original.length];
        Arrays.fill(original, (byte) 0x11);
        Arrays.fill(replacement, (byte) 0x22);
        ContractTestUtils.createFile(getFileSystem(), file, true, original);

        try (FSDataInputStream stream = getFileSystem().open(file)) {
            ContractTestUtils.createFile(getFileSystem(), file, true, replacement);

            FileRange range = FileRange.createFileRange(0, 4096);
            stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);

            try {
                range.getData().get(30, TimeUnit.SECONDS);
                fail("Expected the conditional ranged GET to reject the replacement object");
            } catch (ExecutionException expected) {
                Throwable current = expected;
                while (current != null && !(current instanceof PathIOException)) {
                    current = current.getCause();
                }
                assertNotNull("Expected a path-aware remote-change failure", current);
                assertTrue(
                        "Unexpected remote-change message: " + current.getMessage(),
                        current.getMessage().contains("Remote object changed during vectored read"));
            }
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    /**
     * Live OCI change-detection contract across a sustained stream: a first
     * vectored batch succeeds, the object is overwritten, and the next batch
     * on the already-open stream must fail against its pinned ETag.
     */
    @Test
    public void testOpenStreamRejectsOverwriteBetweenVectoredBatches() throws Exception {
        Path file = path("vectored-overwrite-between-batches.bin");
        byte[] original = new byte[32 * 1024];
        byte[] replacement = new byte[original.length];
        Arrays.fill(original, (byte) 0x31);
        Arrays.fill(replacement, (byte) 0x72);
        ContractTestUtils.createFile(getFileSystem(), file, true, original);

        try (FSDataInputStream stream = getFileSystem().open(file)) {
            FileRange first = FileRange.createFileRange(0, 4096);
            stream.readVectored(Collections.singletonList(first), ByteBuffer::allocate);
            ByteBuffer firstData = first.getData().get(30, TimeUnit.SECONDS);
            while (firstData.hasRemaining()) {
                assertEquals((byte) 0x31, firstData.get());
            }

            ContractTestUtils.createFile(getFileSystem(), file, true, replacement);
            FileRange second = FileRange.createFileRange(16 * 1024, 4096);
            stream.readVectored(Collections.singletonList(second), ByteBuffer::allocate);
            assertRemoteChangeFailure(second);
        } finally {
            getFileSystem().delete(file, false);
        }
    }

    private static String parquetValue(String prefix, int row) {
        String seed = prefix + '-' + row + '-';
        StringBuilder value = new StringBuilder(192);
        while (value.length() < 192) {
            value.append(seed);
        }
        return value.substring(0, 192);
    }

    private static void assertRemoteChangeFailure(FileRange range) throws Exception {
        try {
            range.getData().get(30, TimeUnit.SECONDS);
            fail("Expected the conditional ranged GET to reject the replacement object");
        } catch (ExecutionException expected) {
            Throwable current = expected;
            while (current != null && !(current instanceof PathIOException)) {
                current = current.getCause();
            }
            assertNotNull("Expected a path-aware remote-change failure", current);
            assertTrue(
                    "Unexpected remote-change message: " + current.getMessage(),
                    current.getMessage().contains("Remote object changed during vectored read"));
        }
    }
}
