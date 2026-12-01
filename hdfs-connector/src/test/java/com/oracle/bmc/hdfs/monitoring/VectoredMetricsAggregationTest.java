/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.oracle.bmc.hdfs.store.BmcPropertyAccessor;
import com.oracle.bmc.monitoring.Monitoring;
import com.oracle.bmc.monitoring.model.MetricDataDetails;
import com.oracle.bmc.monitoring.requests.PostMetricDataRequest;
import com.oracle.bmc.monitoring.responses.PostMetricDataResponse;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.fs.FSInputStream;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

public class VectoredMetricsAggregationTest {
    @Test
    public void monitoringPayloadSumsTotalsAndPreservesGaugesWithoutLatencyMetrics() throws Exception {
        Monitoring client = mock(Monitoring.class);
        when(client.postMetricData(any(PostMetricDataRequest.class))).thenReturn(
                PostMetricDataResponse.builder().build());
        OCIMonitorPlugin plugin = newPlugin(client);

        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.setEnabled(true);
        handler.setBucketName("bucket");
        handler.setMaxBacklogBeforeDrop(100);
        handler.setListOfPlugins(Collections.singletonList(plugin));
        handler.init();
        try {
            StatsMonitorInputStream stream = new StatsMonitorInputStream(mock(FSInputStream.class), handler, null);
            stream.recordVectoredReadRangeLogicalCount(0);
            stream.recordVectoredBatchStats(3, 2, 1, 100, 120, 20, 3, 1, 2, 1, 2, 5, 7, 120);
            stream.recordVectoredBatchStats(5, 4, 1, 300, 340, 40, 4, 2, 1, 2, 0, 1, 3, 0);
            stream.recordVectoredBatchReadyTime(10, null);
            stream.recordVectoredBatchReadyTime(30, null);
            handler.getExecutorService().submit(() -> {}).get(5, TimeUnit.SECONDS);

            emit(plugin);

            ArgumentCaptor<PostMetricDataRequest> requests = ArgumentCaptor.forClass(PostMetricDataRequest.class);
            verify(client, atLeastOnce()).postMetricData(requests.capture());
            Map<String, Double> values = new HashMap<>();
            for (PostMetricDataRequest request : requests.getAllValues()) {
                for (MetricDataDetails metric : request.getPostMetricDataDetails().getMetricData()) {
                    assertEquals("cluster", metric.getDimensions().get("ID"));
                    assertEquals("bucket", metric.getDimensions().get("BUCKET"));
                    assertEquals(1, metric.getDatapoints().size());
                    values.put(metric.getName(), metric.getDatapoints().get(0).getValue());
                }
            }
            assertValue(values, OCIMetricKeys.VECTORED_READ_RANGE_LOGICAL_COUNT, 8);
            assertValue(values, OCIMetricKeys.VECTORED_PHYSICAL_READ_COUNT, 6);
            assertValue(values, OCIMetricKeys.VECTORED_MERGED_RANGE_COUNT, 2);
            assertValue(values, OCIMetricKeys.VECTORED_LOGICAL_BYTES, 400);
            assertValue(values, OCIMetricKeys.VECTORED_PHYSICAL_BYTES, 460);
            assertValue(values, OCIMetricKeys.VECTORED_GAP_BYTES, 60);
            assertValue(values, OCIMetricKeys.VECTORED_WIRE_ATTEMPT_COUNT, 7);
            assertValue(values, OCIMetricKeys.VECTORED_REJECTED_EXECUTION_COUNT, 3);
            assertValue(values, OCIMetricKeys.VECTORED_CANCELLED_READ_COUNT, 3);
            assertValue(values, OCIMetricKeys.VECTORED_ETAG_VIOLATION_COUNT, 3);
            assertValue(values, OCIMetricKeys.VECTORED_ACTIVE_REQUEST_COUNT, 0);
            assertValue(values, OCIMetricKeys.VECTORED_PENDING_REQUEST_COUNT, 1);
            assertValue(values, OCIMetricKeys.VECTORED_PENDING_REQUEST_HIGH_WATER_MARK, 7);
            assertValue(values, OCIMetricKeys.VECTORED_ACTIVE_BYTES, 0);
            assertValue(values, OCIMetricKeys.VECTORED_BATCH_READY_TIME + "_COUNT", 2);
            assertValue(values, OCIMetricKeys.VECTORED_BATCH_READY_TIME + "_OVERALL_LATENCY", 20);
            assertEquals(16, values.size());
            assertFalse(values.containsKey(OCIMetricKeys.VECTORED_PHYSICAL_READ_COUNT + "_OVERALL_LATENCY"));
            assertFalse(values.containsKey(OCIMetricKeys.VECTORED_LOGICAL_BYTES + "_OVERALL_LATENCY"));
        } finally {
            handler.setAwaitingShutdown(true);
            handler.getExecutorService().shutdownNow();
            assertTrue(handler.getExecutorService().awaitTermination(5, TimeUnit.SECONDS));
            plugin.shutdown();
        }
    }

    @Test
    public void disabledMonitoringDoesNotSubmitValueMetrics() {
        OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
        handler.recordValue(OCIMetricKeys.VECTORED_PHYSICAL_READ_COUNT, 2, OCIMetricWithValue.Aggregation.SUM);
        assertNull(handler.getExecutorService());
    }

    @Test
    public void gaugesIgnoreLateOlderSamplesAndMonitoringPostFailuresAreContained() throws Exception {
        Monitoring client = mock(Monitoring.class);
        when(client.postMetricData(any(PostMetricDataRequest.class)))
                .thenReturn(PostMetricDataResponse.builder().__httpStatusCode__(429).build())
                .thenReturn(PostMetricDataResponse.builder().__httpStatusCode__(500).build())
                .thenThrow(new IllegalStateException("Monitoring unavailable"));
        OCIMonitorPlugin plugin = newPlugin(client);
        try {
            OCIMetricWithValue older = new OCIMetricWithValue(OCIMetricKeys.VECTORED_ACTIVE_REQUEST_COUNT,
                    9, OCIMetricWithValue.Aggregation.LATEST, "bucket");
            Thread.sleep(5);
            OCIMetricWithValue newer = new OCIMetricWithValue(OCIMetricKeys.VECTORED_ACTIVE_REQUEST_COUNT,
                    1, OCIMetricWithValue.Aggregation.LATEST, "bucket");
            assertTrue(newer.getRecordedTime() > older.getRecordedTime());
            plugin.accept(newer);
            plugin.accept(older);
            emit(plugin);
            plugin.accept(new OCIMetricWithValue(OCIMetricKeys.VECTORED_PHYSICAL_READ_COUNT,
                    5, OCIMetricWithValue.Aggregation.SUM, "bucket"));
            emit(plugin);
            plugin.accept(new OCIMetricWithValue(OCIMetricKeys.VECTORED_LOGICAL_BYTES,
                    20, OCIMetricWithValue.Aggregation.SUM, "bucket"));
            emit(plugin);
            ArgumentCaptor<PostMetricDataRequest> requests = ArgumentCaptor.forClass(PostMetricDataRequest.class);
            verify(client, times(3)).postMetricData(requests.capture());
            MetricDataDetails gauge = requests.getAllValues().get(0).getPostMetricDataDetails().getMetricData().get(0);
            assertEquals(OCIMetricKeys.VECTORED_ACTIVE_REQUEST_COUNT, gauge.getName());
            assertEquals(1.0, gauge.getDatapoints().get(0).getValue(), 0.0);
            assertEquals(newer.getRecordedTime(), gauge.getDatapoints().get(0).getTimestamp().getTime());
        } finally {
            plugin.shutdown();
        }
    }

    private static OCIMonitorPlugin newPlugin(Monitoring client) throws Exception {
        OCIMonitorPlugin plugin = new OCIMonitorPlugin(
                "https://telemetry-ingestion.unit-test", "compartment", "cluster", "group", "namespace",
                true, 1_000_000, 1000, client, "bucket", mock(BmcPropertyAccessor.class), "object-namespace");
        Field emitterField = OCIMonitorPlugin.class.getDeclaredField("handOffES");
        emitterField.setAccessible(true);
        ScheduledExecutorService emitter = (ScheduledExecutorService) emitterField.get(plugin);
        emitter.shutdownNow();
        assertTrue(emitter.awaitTermination(5, TimeUnit.SECONDS));
        return plugin;
    }

    private static void emit(OCIMonitorPlugin plugin) throws Exception {
        Method emit = OCIMonitorPlugin.class.getDeclaredMethod("doOneRun");
        emit.setAccessible(true);
        emit.invoke(plugin);
    }

    private static void assertValue(Map<String, Double> values, String key, long expected) {
        assertTrue("Missing metric " + key, values.containsKey(key));
        assertEquals(key, (double) expected, values.get(key), 0.0);
    }
}
