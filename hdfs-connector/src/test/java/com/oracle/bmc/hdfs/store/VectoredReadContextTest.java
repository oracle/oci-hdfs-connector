/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for {@link VectoredReadContext}.
 */
public class VectoredReadContextTest {

    @Test
    public void testDefaultValues() {
        VectoredReadContext context = VectoredReadContext.getDefault();

        assertNotNull(context);
        assertEquals(VectoredReadContext.DEFAULT_MIN_SEEK_FOR_VECTOR_READS,
                context.getMinSeekForVectorReads());
        assertEquals(VectoredReadContext.DEFAULT_MAX_READ_SIZE_FOR_VECTOR_READS,
                context.getMaxReadSizeForVectorReads());
        assertEquals(VectoredReadContext.DEFAULT_ACTIVE_RANGE_READS,
                context.getActiveRangeReads());
        assertEquals(VectoredReadContext.DEFAULT_MAX_RANGES_PER_REQUEST,
                context.getMaxRangesPerRequest());
        assertEquals(VectoredReadContext.DEFAULT_MAX_TOTAL_REQUESTED_BYTES,
                context.getMaxTotalRequestedBytes());
        assertEquals(VectoredReadContext.DEFAULT_MAX_PHYSICAL_READS,
                context.getMaxPhysicalReads());
        assertTrue(context.isChangeDetectionEnabled());
    }

    @Test
    public void testDefaultConstants() {
        // Verify default constants match design document
        assertEquals(128 * 1024, VectoredReadContext.DEFAULT_MIN_SEEK_FOR_VECTOR_READS);  // 128KB
        assertEquals(2 * 1024 * 1024, VectoredReadContext.DEFAULT_MAX_READ_SIZE_FOR_VECTOR_READS);  // 2MB
        assertEquals(4, VectoredReadContext.DEFAULT_ACTIVE_RANGE_READS);
        assertEquals(1024, VectoredReadContext.DEFAULT_MAX_RANGES_PER_REQUEST);
        assertEquals(1024L * 1024 * 1024,
                VectoredReadContext.DEFAULT_MAX_TOTAL_REQUESTED_BYTES);
        assertEquals(1024, VectoredReadContext.DEFAULT_MAX_PHYSICAL_READS);
    }

    @Test
    public void testBuilderWithCustomValues() {
        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(64 * 1024)  // 64KB
                .maxReadSizeForVectorReads(4 * 1024 * 1024)  // 4MB
                .activeRangeReads(8)
                .maxRangesPerRequest(256)
                .maxTotalRequestedBytes(64L * 1024 * 1024)
                .maxPhysicalReads(128)
                .changeDetectionEnabled(true)
                .build();

        assertEquals(64 * 1024, context.getMinSeekForVectorReads());
        assertEquals(4 * 1024 * 1024, context.getMaxReadSizeForVectorReads());
        assertEquals(8, context.getActiveRangeReads());
        assertEquals(256, context.getMaxRangesPerRequest());
        assertEquals(64L * 1024 * 1024, context.getMaxTotalRequestedBytes());
        assertEquals(128, context.getMaxPhysicalReads());
        assertTrue(context.isChangeDetectionEnabled());
    }

    @Test
    public void testChangeDetectionCanBeExplicitlyDisabled() {
        VectoredReadContext context = VectoredReadContext.builder()
                .changeDetectionEnabled(false)
                .build();

        assertFalse(context.isChangeDetectionEnabled());
    }

    @Test
    public void testBuilderWithPartialValues() {
        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(256 * 1024)  // Only override minSeek
                .build();

        assertEquals(256 * 1024, context.getMinSeekForVectorReads());
        assertEquals(VectoredReadContext.DEFAULT_MAX_READ_SIZE_FOR_VECTOR_READS,
                context.getMaxReadSizeForVectorReads());
        assertEquals(VectoredReadContext.DEFAULT_ACTIVE_RANGE_READS,
                context.getActiveRangeReads());
    }

    @Test
    public void testValidateSuccess() {
        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(0)  // 0 is valid (disable merging)
                .maxReadSizeForVectorReads(1)
                .activeRangeReads(1)
                .build();

        // Should not throw
        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateNegativeMinSeek() {
        VectoredReadContext context = VectoredReadContext.builder()
                .minSeekForVectorReads(-1)
                .build();

        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateZeroMaxReadSize() {
        VectoredReadContext context = VectoredReadContext.builder()
                .maxReadSizeForVectorReads(0)
                .build();

        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateNegativeMaxReadSize() {
        VectoredReadContext context = VectoredReadContext.builder()
                .maxReadSizeForVectorReads(-1)
                .build();

        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateZeroActiveRangeReads() {
        VectoredReadContext context = VectoredReadContext.builder()
                .activeRangeReads(0)
                .build();

        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateNegativeActiveRangeReads() {
        VectoredReadContext context = VectoredReadContext.builder()
                .activeRangeReads(-1)
                .build();

        context.validate();
    }

    @Test
    public void testToString() {
        VectoredReadContext context = VectoredReadContext.getDefault();
        String str = context.toString();

        assertNotNull(str);
        // Verify it contains key field names
        assert str.contains("minSeekForVectorReads");
        assert str.contains("maxReadSizeForVectorReads");
        assert str.contains("activeRangeReads");
        assert str.contains("changeDetectionEnabled");
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateActiveRangeReadsExceedsMax() {
        VectoredReadContext context = VectoredReadContext.builder()
                .activeRangeReads(VectoredReadContext.MAX_ACTIVE_RANGE_READS + 1)
                .build();

        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateMaxReadSizeExceedsMax() {
        VectoredReadContext context = VectoredReadContext.builder()
                .maxReadSizeForVectorReads(VectoredReadContext.MAX_READ_SIZE_FOR_VECTOR_READS + 1)
                .build();

        context.validate();
    }

    @Test
    public void testValidateAtMaxActiveRangeReads() {
        VectoredReadContext context = VectoredReadContext.builder()
                .activeRangeReads(VectoredReadContext.MAX_ACTIVE_RANGE_READS)
                .build();

        // Should not throw
        context.validate();
    }

    @Test
    public void testValidateAtMaxReadSize() {
        VectoredReadContext context = VectoredReadContext.builder()
                .maxReadSizeForVectorReads(VectoredReadContext.MAX_READ_SIZE_FOR_VECTOR_READS)
                .build();

        // Should not throw
        context.validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateZeroMaxRangesPerRequest() {
        VectoredReadContext.builder().maxRangesPerRequest(0).build().validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateZeroMaxTotalRequestedBytes() {
        VectoredReadContext.builder().maxTotalRequestedBytes(0).build().validate();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateZeroMaxPhysicalReads() {
        VectoredReadContext.builder().maxPhysicalReads(0).build().validate();
    }
    @Test
    public void testAsyncTransportLimitsValidateInExistingContext() {
        for (VectoredReadContext invalid : new VectoredReadContext[] {
                VectoredReadContext.builder().asyncMaxConcurrency(0).build(),
                VectoredReadContext.builder().asyncMaxConcurrency(65).build(),
                VectoredReadContext.builder().asyncQueueCapacity(0).build(),
                VectoredReadContext.builder().asyncMaxInFlightBytes(-1).build()}) {
            try {
                invalid.validate();
                org.junit.Assert.fail("Expected invalid async transport limits to fail");
            } catch (IllegalArgumentException expected) {
                org.junit.Assert.assertTrue(expected.getMessage().contains("async"));
            }
        }
        VectoredReadContext.builder().asyncMaxConcurrency(64).asyncMaxInFlightBytes(0).build().validate();
    }

}
