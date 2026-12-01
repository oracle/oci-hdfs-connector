/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import java.util.Objects;

/** A counter, byte total, or gauge whose value is independent of request latency. */
public final class OCIMetricWithValue extends OCIMetric {
    public enum Aggregation {
        SUM,
        LATEST,
        MAXIMUM
    }

    private final long value;
    private final Aggregation aggregation;

    public OCIMetricWithValue(String key, long value, Aggregation aggregation, String bucketName) {
        super(0, key, null, bucketName, 0, 0, 0);
        this.value = value;
        this.aggregation = Objects.requireNonNull(aggregation, "aggregation");
    }

    public long getValue() {
        return value;
    }

    public Aggregation getAggregation() {
        return aggregation;
    }
}
