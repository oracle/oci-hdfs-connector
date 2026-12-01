/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.circuitbreaker.CallNotAllowedException;
import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.hdfs.waiter.CappedExponentialBackoffStrategy;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.model.ListObjects;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.requests.HeadObjectRequest;
import com.oracle.bmc.objectstorage.requests.ListObjectsRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import com.oracle.bmc.objectstorage.responses.HeadObjectResponse;
import com.oracle.bmc.objectstorage.responses.ListObjectsResponse;
import com.oracle.bmc.retrier.RetryConfiguration;
import java.io.ByteArrayInputStream;
import java.util.Collections;
import java.util.Date;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class BmcRequestRecoveryTest {
    private Configuration enabled() {
        Configuration conf = new Configuration(false);
        conf.setBoolean("fs.oci.client.retry.backoff.capped", true);
        conf.setBoolean("fs.oci.client.retry.circuitbreaker.open.enabled", true);
        return conf;
    }

    private BmcDataStore store(Configuration conf, ObjectStorage client) {
        return new BmcDataStore(new BmcPropertyAccessor(conf, ""), client, "namespace", "bucket",
                new FileSystem.Statistics("oci"), mock(OCIMonitorPluginHandler.class));
    }

    private void assertRecovery(RetryConfiguration config) {
        assertNotNull(config);
        assertTrue(config.getDelayStrategy() instanceof CappedExponentialBackoffStrategy);
        assertTrue(config.getRetryCondition().shouldBeRetried(BmcException.createClientSide("open",
                CallNotAllowedException.createCallNotAllowedException("open", false), null, null)));
        assertFalse(config.getRetryCondition().shouldBeRetried(new BmcException(403, "NotAuthorized", "", null)));
    }

    @Test
    public void headAndListRequestOverridesReceiveRecoverySettings() throws Exception {
        ObjectStorage client = mock(ObjectStorage.class);
        when(client.headObject(any(HeadObjectRequest.class))).thenReturn(
                HeadObjectResponse.builder().contentLength(4L).lastModified(new Date(0)).build());
        when(client.listObjects(any(ListObjectsRequest.class))).thenReturn(ListObjectsResponse.builder()
                .listObjects(ListObjects.builder().objects(Collections.emptyList()).prefixes(Collections.emptyList()).build())
                .build());
        try (BmcDataStore store = store(enabled(), client)) {
            assertEquals(4, store.getFileStatus(new Path("/file")).getLen());
            assertTrue(store.listDirectory(new Path("/directory")).isEmpty());
        }
        ArgumentCaptor<HeadObjectRequest> head = ArgumentCaptor.forClass(HeadObjectRequest.class);
        ArgumentCaptor<ListObjectsRequest> list = ArgumentCaptor.forClass(ListObjectsRequest.class);
        verify(client).headObject(head.capture());
        verify(client).listObjects(list.capture());
        assertRecovery(head.getValue().getRetryConfiguration());
        assertRecovery(list.getValue().getRetryConfiguration());
    }

    @Test
    public void allBuiltInReadModesKeepOpenSeekBehaviorAndConfigureGetRequests() throws Exception {
        for (int mode = 0; mode < 4; mode++) {
            Configuration conf = enabled();
            conf.setBoolean(BmcProperties.IN_MEMORY_READ_BUFFER.getPropertyName(), mode == 1);
            conf.setBoolean(BmcProperties.READ_AHEAD.getPropertyName(), mode >= 2);
            conf.setInt(BmcProperties.READ_AHEAD_BLOCK_COUNT.getPropertyName(), mode == 3 ? 2 : 1);
            ObjectStorage client = mock(ObjectStorage.class);
            when(client.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> {
                GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                assertRecovery(request.getRetryConfiguration());
                int start = request.getRange() == null ? 0 : request.getRange().getStartByte().intValue();
                return GetObjectResponse.builder().contentLength((long) (4 - start))
                        .contentRange(request.getRange())
                        .inputStream(new ByteArrayInputStream(new byte[] {1, 2, 3, 4}, start, 4 - start)).build();
            });
            Path path = new Path("/file");
            FileStatus status = new FileStatus(4, false, 1, 4096, 0, path);
            try (BmcDataStore store = store(conf, client);
                 FSInputStream stream = store.openReadStream(status, path, 4096, new FileSystem.Statistics("oci"))) {
                assertEquals(1, stream.read());
                stream.seek(2);
                assertEquals(3, stream.read());
            }
            verify(client, atLeastOnce()).getObject(any(GetObjectRequest.class));
        }
    }
}
