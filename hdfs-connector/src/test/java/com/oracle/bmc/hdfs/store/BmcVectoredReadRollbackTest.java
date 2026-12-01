/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import static com.oracle.bmc.hdfs.BmcConstants.*;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class BmcVectoredReadRollbackTest {
    @Test
    public void defaultAndBucketOverride() {
        Configuration conf = new Configuration(false);
        BmcPropertyAccessor properties = new BmcPropertyAccessor(conf, ".bucket.namespace");
        assertTrue(properties.asBoolean().get(BmcProperties.VECTORED_READ_ENABLED));
        conf.setBoolean(VECTORED_READ_ENABLED_KEY, false);
        assertFalse(properties.asBoolean().get(BmcProperties.VECTORED_READ_ENABLED));
        conf.setBoolean(VECTORED_READ_ENABLED_KEY + ".bucket.namespace", true);
        assertTrue(properties.asBoolean().get(BmcProperties.VECTORED_READ_ENABLED));
    }

    @Test
    public void rollbackUsesSynchronousFallbackAcrossBuiltInModes() throws Exception {
        byte[] data = {10, 20, 30, 40, 50, 60, 70, 80};
        for (int mode = 0; mode < 4; mode++) {
            Configuration conf = new Configuration(false);
            conf.setBoolean(VECTORED_READ_ENABLED_KEY, false);
            conf.setBoolean(IN_MEMORY_READ_BUFFER_KEY, mode == 1);
            conf.setBoolean(READ_AHEAD_KEY, mode >= 2);
            conf.setInt(READ_AHEAD_BLOCK_COUNT_KEY, mode == 3 ? 2 : 1);
            conf.setInt(READ_MAX_RETRIES_KEY, 0);
            ObjectStorage client = mock(ObjectStorage.class);
            when(client.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> {
                GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                Range range = request.getRange();
                int start = range == null ? 0 : range.getStartByte().intValue();
                int end = range == null || range.getEndByte() == null ? data.length
                        : Math.min(data.length, range.getEndByte().intValue() + 1);
                return GetObjectResponse.builder().eTag("v1")
                        .contentLength((long) (end - start))
                        .contentRange(new Range((long) start, (long) end - 1))
                        .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(data, start, end)))
                        .build();
            });
            FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
            Path path = new Path("oci://bucket@namespace/file");
            FileStatus status = new BmcFileStatus(data.length, false, 1, 4096, 0, path, "v1");
            BmcDataStore store = new BmcDataStore(
                    new BmcPropertyAccessor(conf, ".bucket.namespace"), client,
                    "namespace", "bucket", statistics, mock(OCIMonitorPluginHandler.class));
            try (FSInputStream stream = store.openReadStream(status, path, 8, statistics)) {
                assertFalse("mode " + mode,
                        ((StreamCapabilities) stream).hasCapability(StreamCapabilities.VECTOREDIO));
                FileRange range = FileRange.createFileRange(2, 3);
                stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
                assertTrue("fallback must complete synchronously", range.getData().isDone());
                ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
                byte[] actual = new byte[result.remaining()];
                result.get(actual);
                assertArrayEquals(new byte[] {30, 40, 50}, actual);
            } finally {
                store.close();
            }
        }
    }
}
