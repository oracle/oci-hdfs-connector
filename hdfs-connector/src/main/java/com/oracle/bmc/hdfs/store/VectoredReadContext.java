/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

/**
 * Immutable configuration context for vectored read operations.
 * Holds configuration parameters that control range merging and parallelism behavior.
 *
 * <p>This class is thread-safe as all fields are final and set at construction time.</p>
 *
 * <h3>Configuration Parameters:</h3>
 * <ul>
 *   <li><b>minSeekForVectorReads</b>: Minimum gap between ranges to avoid merging (default: 128KB).
 *       Ranges closer than this value will be merged into a single GET request.</li>
 *   <li><b>maxReadSizeForVectorReads</b>: Maximum size of a merged range (default: 2MB).
 *       Prevents merging ranges that would result in excessively large requests.</li>
 *   <li><b>activeRangeReads</b>: Maximum concurrent range reads per stream (default: 4).
 *       Controls parallelism for vectored read operations.</li>
 *   <li><b>maxRangesPerRequest</b>: Maximum logical ranges in one call (default: 1,024).</li>
 *   <li><b>maxTotalRequestedBytes</b>: Maximum aggregate bytes requested by one call
 *       (default: 1 GiB).</li>
 *   <li><b>maxPhysicalReads</b>: Maximum Object Storage range reads planned for one call
 *       after coalescing (default: 1,024).</li>
 *   <li><b>asyncMaxConcurrency</b>: Maximum concurrent async range GETs across all streams
 *       in one datastore (default: 4).</li>
 *   <li><b>asyncQueueCapacity</b>: Maximum async range GETs waiting for datastore admission
 *       (default: 64).</li>
 *   <li><b>asyncMaxInFlightBytes</b>: Aggregate byte reservation budget for active async
 *       range GETs in one datastore (default: 256 MiB; zero disables the byte limit).</li>
 * </ul>
 *
 * <p>The async limits apply only when the async vectored transport is enabled and available.</p>
 */
@Getter
@Builder
@ToString
public class VectoredReadContext {

    /**
     * Default minimum seek size: 128 KB.
     * Ranges closer than this threshold will be merged.
     */
    public static final int DEFAULT_MIN_SEEK_FOR_VECTOR_READS = 128 * 1024;

    /**
     * Default maximum merged range size: 2 MB.
     * Merged ranges will not exceed this size.
     */
    public static final int DEFAULT_MAX_READ_SIZE_FOR_VECTOR_READS = 2 * 1024 * 1024;

    /**
     * Default number of active range reads: 4.
     * Controls concurrent GET requests per vectored read operation.
     */
    public static final int DEFAULT_ACTIVE_RANGE_READS = 4;

    /** Default maximum number of logical ranges accepted in one call. */
    public static final int DEFAULT_MAX_RANGES_PER_REQUEST = 1024;

    /** Default maximum aggregate requested bytes accepted in one call: 1 GiB. */
    public static final long DEFAULT_MAX_TOTAL_REQUESTED_BYTES = 1024L * 1024 * 1024;

    /** Default maximum number of physical range reads planned for one call. */
    public static final int DEFAULT_MAX_PHYSICAL_READS = 1024;

    /**
     * Maximum allowed concurrent range reads to prevent resource exhaustion.
     */
    public static final int MAX_ACTIVE_RANGE_READS = 64;

    /**
     * Maximum allowed merged range size (100 MB) to prevent memory exhaustion.
     */
    public static final int MAX_READ_SIZE_FOR_VECTOR_READS = 100 * 1024 * 1024;

    /**
     * Minimum gap between ranges to avoid merging.
     * If the gap between two consecutive ranges is less than this value,
     * they may be merged into a single GET request to reduce latency.
     */
    @Builder.Default
    private final int minSeekForVectorReads = DEFAULT_MIN_SEEK_FOR_VECTOR_READS;

    /**
     * Maximum size of a merged range in bytes.
     * Prevents excessive memory usage and bandwidth waste from large merged ranges.
     */
    @Builder.Default
    private final int maxReadSizeForVectorReads = DEFAULT_MAX_READ_SIZE_FOR_VECTOR_READS;

    /**
     * Maximum concurrent range reads per vectored read operation.
     * Higher values increase parallelism but consume more threads.
     */
    @Builder.Default
    private final int activeRangeReads = DEFAULT_ACTIVE_RANGE_READS;

    /** Maximum number of logical ranges accepted in one vectored-read call. */
    @Builder.Default
    private final int maxRangesPerRequest = DEFAULT_MAX_RANGES_PER_REQUEST;

    /** Maximum sum of logical range lengths accepted in one vectored-read call. */
    @Builder.Default
    private final long maxTotalRequestedBytes = DEFAULT_MAX_TOTAL_REQUESTED_BYTES;

    /** Maximum number of physical Object Storage reads planned after range coalescing. */
    @Builder.Default
    private final int maxPhysicalReads = DEFAULT_MAX_PHYSICAL_READS;

    /**
     * Whether to enforce ETag consistency across all range requests in a batch.
     * Enabled by default so a vectored result cannot combine bytes from different
     * object versions.
     */
    @Builder.Default
    private final boolean changeDetectionEnabled = true;

    /** Async-only limit on concurrent range GETs across all streams in one datastore; default: 4. */
    @Builder.Default
    private final int asyncMaxConcurrency = 4;

    /** Async-only limit on range GETs waiting for datastore admission; default: 64. */
    @Builder.Default
    private final int asyncQueueCapacity = 64;

    /** Async-only datastore byte reservation budget; default: 256 MiB, zero disables the byte limit. */
    @Builder.Default
    private final long asyncMaxInFlightBytes = 256L * 1024 * 1024;

    /**
     * Creates a VectoredReadContext with default values.
     *
     * @return a new VectoredReadContext with default configuration
     */
    public static VectoredReadContext getDefault() {
        return VectoredReadContext.builder().build();
    }

    /**
     * Validates the configuration parameters.
     *
     * @throws IllegalArgumentException if any parameter is invalid
     */
    public void validate() {
        if (asyncMaxConcurrency < 1 || asyncMaxConcurrency > MAX_ACTIVE_RANGE_READS
                || asyncQueueCapacity < 1 || asyncMaxInFlightBytes < 0) {
            throw new IllegalArgumentException("Invalid async vectored transport limits");
        }
        if (minSeekForVectorReads < 0) {
            throw new IllegalArgumentException(
                    "minSeekForVectorReads must be non-negative, got: " + minSeekForVectorReads);
        }
        if (maxReadSizeForVectorReads <= 0) {
            throw new IllegalArgumentException(
                    "maxReadSizeForVectorReads must be positive, got: " + maxReadSizeForVectorReads);
        }
        if (maxReadSizeForVectorReads > MAX_READ_SIZE_FOR_VECTOR_READS) {
            throw new IllegalArgumentException(
                    "maxReadSizeForVectorReads exceeds maximum of " + MAX_READ_SIZE_FOR_VECTOR_READS +
                    ", got: " + maxReadSizeForVectorReads);
        }
        if (activeRangeReads <= 0) {
            throw new IllegalArgumentException(
                    "activeRangeReads must be positive, got: " + activeRangeReads);
        }
        if (activeRangeReads > MAX_ACTIVE_RANGE_READS) {
            throw new IllegalArgumentException(
                    "activeRangeReads exceeds maximum of " + MAX_ACTIVE_RANGE_READS +
                    ", got: " + activeRangeReads);
        }
        if (maxRangesPerRequest <= 0) {
            throw new IllegalArgumentException(
                    "maxRangesPerRequest must be positive, got: " + maxRangesPerRequest);
        }
        if (maxTotalRequestedBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxTotalRequestedBytes must be positive, got: " + maxTotalRequestedBytes);
        }
        if (maxPhysicalReads <= 0) {
            throw new IllegalArgumentException(
                    "maxPhysicalReads must be positive, got: " + maxPhysicalReads);
        }
    }
}
