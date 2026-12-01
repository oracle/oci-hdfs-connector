/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

/**
 * End-of-stream snapshot of vectored-read activity.
 */
public class OCIMetricWithVectoredReadCounts extends OCIMetric {
    private final long operations;
    private final long rangesRequested;
    private final long rangesMerged;
    private final long bytesDiscarded;
    private final long changeDetectionViolations;
    private final long exceptions;

    public OCIMetricWithVectoredReadCounts(
            String key,
            double overallTime,
            String bucketName,
            long operations,
            long rangesRequested,
            long rangesMerged,
            long bytesDiscarded,
            long changeDetectionViolations,
            long exceptions) {
        super(overallTime, key, null, bucketName, 0, 0, 0);
        this.operations = operations;
        this.rangesRequested = rangesRequested;
        this.rangesMerged = rangesMerged;
        this.bytesDiscarded = bytesDiscarded;
        this.changeDetectionViolations = changeDetectionViolations;
        this.exceptions = exceptions;
    }

    public long getOperations() {
        return operations;
    }

    public long getRangesRequested() {
        return rangesRequested;
    }

    public long getRangesMerged() {
        return rangesMerged;
    }

    public long getBytesDiscarded() {
        return bytesDiscarded;
    }

    public long getChangeDetectionViolations() {
        return changeDetectionViolations;
    }

    public long getExceptions() {
        return exceptions;
    }

    @Override
    public String toString() {
        return super.toString() + " OCIMetricWithVectoredReadCounts{" +
                "operations=" + operations +
                ", rangesRequested=" + rangesRequested +
                ", rangesMerged=" + rangesMerged +
                ", bytesDiscarded=" + bytesDiscarded +
                ", changeDetectionViolations=" + changeDetectionViolations +
                ", exceptions=" + exceptions +
                '}';
    }
}
