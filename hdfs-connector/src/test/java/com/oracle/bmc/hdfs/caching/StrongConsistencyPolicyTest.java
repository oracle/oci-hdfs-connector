/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.caching;

import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import com.oracle.bmc.objectstorage.transfer.DownloadManager;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class StrongConsistencyPolicyTest {
    @Test
    public void closesEveryConditionalCacheValidationResponse() {
        ObjectStorage client = mock(ObjectStorage.class);
        DownloadManager downloads = mock(DownloadManager.class);
        StrongConsistencyPolicy policy = new StrongConsistencyPolicy();
        GetObjectRequest request = request("v1");
        CachingObjectStorage.GetObjectResponseCacheValue cached = cached("v1");
        List<TrackedBody> probes = new ArrayList<>();
        when(client.getObject(any(GetObjectRequest.class))).thenAnswer(call -> {
            TrackedBody body = new TrackedBody();
            probes.add(body);
            return GetObjectResponse.builder().inputStream(body).eTag("v1")
                    .contentLength(1L).__httpStatusCode__(206).build();
        });

        for (int i = 0; i < 3; i++) {
            assertNull(policy.initiateRequest(
                    client, downloads, request, policy.constructKey(request), cached));
        }

        assertEquals(3, probes.size());
        for (TrackedBody body : probes) {
            assertTrue("Cache-validation response has no downstream owner", body.closed);
        }
        ArgumentCaptor<GetObjectRequest> requests = ArgumentCaptor.forClass(GetObjectRequest.class);
        verify(client, times(3)).getObject(requests.capture());
        for (GetObjectRequest probe : requests.getAllValues()) {
            assertEquals("v1", probe.getIfMatch());
            assertEquals(Long.valueOf(0L), probe.getRange().getStartByte());
            assertEquals(Long.valueOf(0L), probe.getRange().getEndByte());
        }
        verifyZeroInteractions(downloads);
    }

    @Test
    public void preservesPreconditionFailureInsteadOfServingCachedBytes() {
        ObjectStorage client = mock(ObjectStorage.class);
        StrongConsistencyPolicy policy = new StrongConsistencyPolicy();
        GetObjectRequest request = request("v1");
        BmcException changed = new BmcException(412, "PreconditionFailed", "changed", "request-id");
        when(client.getObject(any(GetObjectRequest.class))).thenThrow(changed);

        try {
            policy.initiateRequest(client, mock(DownloadManager.class), request,
                    policy.constructKey(request), cached("v1"));
            fail("Changed objects must fail the conditional read");
        } catch (BmcException actual) {
            assertSame(changed, actual);
        }
    }

    @Test
    public void closesNotModifiedResponseWithoutClosingReturnedPayloads() {
        ObjectStorage client = mock(ObjectStorage.class);
        StrongConsistencyPolicy policy = new StrongConsistencyPolicy();
        GetObjectRequest request = request(null);
        TrackedBody validationBody = new TrackedBody();
        TrackedBody payloadBody = new TrackedBody();
        GetObjectResponse payload = GetObjectResponse.builder().inputStream(payloadBody)
                .eTag("v2").__httpStatusCode__(200).build();
        when(client.getObject(any(GetObjectRequest.class))).thenReturn(
                GetObjectResponse.builder().inputStream(validationBody).__httpStatusCode__(304).build(),
                payload);

        assertNull(policy.initiateRequest(client, mock(DownloadManager.class), request,
                policy.constructKey(request), cached("v1")));
        assertTrue(validationBody.closed);
        assertSame(payload, policy.initiateRequest(client, mock(DownloadManager.class), request,
                policy.constructKey(request), cached("v1")));
        assertFalse("The returned payload belongs to the cache loader", payloadBody.closed);
    }

    private static GetObjectRequest request(String etag) {
        return GetObjectRequest.builder().namespaceName("namespace").bucketName("bucket")
                .objectName("object").range(new Range(2L, 3L)).ifMatch(etag).build();
    }

    private static CachingObjectStorage.GetObjectResponseCacheValue cached(String etag) {
        CachingObjectStorage.GetObjectResponseCacheValue cached =
                mock(CachingObjectStorage.GetObjectResponseCacheValue.class);
        when(cached.getOriginalResponse()).thenReturn(GetObjectResponse.builder().eTag(etag).build());
        return cached;
    }

    private static final class TrackedBody extends ByteArrayInputStream {
        private boolean closed;
        private TrackedBody() {
            super(new byte[] {42});
        }
        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
