/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

public class OCIMetricKeys {
    public static final String LIST = "LIST";
    public static final String HEAD = "HEAD";
    public static final String WRITE = "WRITE";
    public static final String READ = "READ";
    public static final String VECTORED_READ = "VECTORED_READ";
    public static final String RANGE_GET = "RANGE_GET";
    public static final String VECTORED_RANGE_QUEUE_WAIT = "VECTORED_RANGE_QUEUE_WAIT";
    public static final String VECTORED_RANGE_GET = "VECTORED_RANGE_GET";
    /** Logical caller ranges submitted in a single vectored read, before range merging. */
    public static final String VECTORED_READ_RANGE_LOGICAL_COUNT =
            "VECTORED_READ_RANGE_LOGICAL_COUNT";
    public static final String VECTORED_BATCH_READY_TIME = "VECTORED_BATCH_READY_TIME";
    public static final String VECTORED_GET_OBJECT_TIME = "VECTORED_GET_OBJECT_TIME";
    public static final String VECTORED_RESPONSE_READ_TIME = "VECTORED_RESPONSE_READ_TIME";
    public static final String VECTORED_BUFFER_COPY_TIME = "VECTORED_BUFFER_COPY_TIME";
    public static final String VECTORED_BUFFER_ALLOCATION_TIME =
            "VECTORED_BUFFER_ALLOCATION_TIME";
    public static final String VECTORED_REQUEST_SIGNING_TIME =
            "VECTORED_REQUEST_SIGNING_TIME";
    public static final String VECTORED_PHYSICAL_READ_COUNT = "VECTORED_PHYSICAL_READ_COUNT";
    public static final String VECTORED_MERGED_RANGE_COUNT = "VECTORED_MERGED_RANGE_COUNT";
    public static final String VECTORED_LOGICAL_BYTES = "VECTORED_LOGICAL_BYTES";
    public static final String VECTORED_PHYSICAL_BYTES = "VECTORED_PHYSICAL_BYTES";
    public static final String VECTORED_GAP_BYTES = "VECTORED_GAP_BYTES";
    public static final String VECTORED_WIRE_ATTEMPT_COUNT = "VECTORED_WIRE_ATTEMPT_COUNT";
    public static final String VECTORED_REJECTED_EXECUTION_COUNT =
            "VECTORED_REJECTED_EXECUTION_COUNT";
    public static final String VECTORED_CANCELLED_READ_COUNT = "VECTORED_CANCELLED_READ_COUNT";
    public static final String VECTORED_ETAG_VIOLATION_COUNT =
            "VECTORED_ETAG_VIOLATION_COUNT";
    public static final String VECTORED_ACTIVE_REQUEST_COUNT = "VECTORED_ACTIVE_REQUEST_COUNT";
    public static final String VECTORED_PENDING_REQUEST_COUNT = "VECTORED_PENDING_REQUEST_COUNT";
    public static final String VECTORED_PENDING_REQUEST_HIGH_WATER_MARK =
            "VECTORED_PENDING_REQUEST_HIGH_WATER_MARK";
    public static final String VECTORED_ACTIVE_BYTES = "VECTORED_ACTIVE_BYTES";

    public static final String DELETE = "DELETE";
    public static final String BATCH_DELETE = "BATCH_DELETE";
    public static final String RENAME = "RENAME";
    public static final String WRITE_PART = "WRITE_PART";
    public static final String WRITE_CREATE_MULTIPART = "WRITE_CREATE_MULTIPART";
    public static final String WRITE_COMMIT_MULTIPART = "WRITE_COMMIT_MULTIPART";
    public static final String WRITE_ABORT_MULTIPART = "WRITE_ABORT_MULTIPART";
}
