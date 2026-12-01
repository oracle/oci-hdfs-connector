/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import org.apache.hadoop.fs.FileRange;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Unit tests for {@link BmcCombinedFileRange}.
 */
public class BmcCombinedFileRangeTest {

    private static final int MIN_SEEK = 128 * 1024;  // 128KB
    private static final int MAX_SIZE = 2 * 1024 * 1024;  // 2MB

    @Test
    public void testCreateSingleRange() {
        FileRange range = FileRange.createFileRange(100, 500);
        BmcCombinedFileRange combined = new BmcCombinedFileRange(100, 600, range);

        assertEquals(100, combined.getOffset());
        assertEquals(500, combined.getLength());
        assertEquals(600, combined.getEnd());
        assertEquals(500, combined.getDataSize());
        assertEquals(0, combined.getGapBytes());
        assertEquals(1, combined.getUnderlyingCount());

        List<FileRange> underlying = combined.getUnderlying();
        assertNotNull(underlying);
        assertEquals(1, underlying.size());
        assertEquals(range, underlying.get(0));
    }

    @Test
    public void testMergeAdjacentRanges() {
        // Two adjacent ranges (no gap)
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(100, 100);

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(100, 200, range2, MIN_SEEK, MAX_SIZE);

        assertTrue(merged);
        assertEquals(0, combined.getOffset());
        assertEquals(200, combined.getLength());
        assertEquals(200, combined.getEnd());
        assertEquals(200, combined.getDataSize());  // 100 + 100
        assertEquals(0, combined.getGapBytes());
        assertEquals(2, combined.getUnderlyingCount());
    }

    @Test
    public void testMergeWithSmallGap() {
        // Gap of 50 bytes (less than minSeek of 128KB)
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(150, 100);

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(150, 250, range2, MIN_SEEK, MAX_SIZE);

        assertTrue(merged);
        assertEquals(0, combined.getOffset());
        assertEquals(250, combined.getLength());  // 0 to 250
        assertEquals(250, combined.getEnd());
        assertEquals(200, combined.getDataSize());  // 100 + 100 (data only)
        assertEquals(50, combined.getGapBytes());  // Gap bytes
        assertEquals(2, combined.getUnderlyingCount());
    }

    @Test
    public void testNoMergeWhenGapTooLarge() {
        // Gap of 200KB (greater than minSeek of 128KB)
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(200 * 1024, 100);

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(200 * 1024, 200 * 1024 + 100, range2, MIN_SEEK, MAX_SIZE);

        assertFalse(merged);
        assertEquals(100, combined.getLength());  // Unchanged
        assertEquals(1, combined.getUnderlyingCount());  // Still just one range
    }

    @Test
    public void testNoMergeWhenExceedsMaxSize() {
        // Combined size would exceed maxSize
        int maxSize = 300;  // Small max size for testing
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(100, 250);  // 100 + 250 = 350 > 300

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(100, 350, range2, MIN_SEEK, maxSize);

        assertFalse(merged);
        assertEquals(100, combined.getLength());  // Unchanged
        assertEquals(1, combined.getUnderlyingCount());
    }

    @Test
    public void testMergeMultipleRanges() {
        // Merge three ranges
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(150, 100);  // gap 50
        FileRange range3 = FileRange.createFileRange(300, 100);  // gap 50

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);

        assertTrue(combined.merge(150, 250, range2, MIN_SEEK, MAX_SIZE));
        assertTrue(combined.merge(300, 400, range3, MIN_SEEK, MAX_SIZE));

        assertEquals(0, combined.getOffset());
        assertEquals(400, combined.getLength());
        assertEquals(300, combined.getDataSize());  // 100 + 100 + 100
        assertEquals(100, combined.getGapBytes());  // 50 + 50
        assertEquals(3, combined.getUnderlyingCount());
    }

    @Test
    public void testMergeExactlyAtMinSeek() {
        // Gap exactly equals minSeek - should NOT merge (gap >= minSeek)
        int minSeek = 100;
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(200, 100);  // gap = 100 = minSeek

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(200, 300, range2, minSeek, MAX_SIZE);

        assertFalse(merged);
    }

    @Test
    public void testMergeJustBelowMinSeek() {
        // Gap is minSeek - 1, should merge
        int minSeek = 100;
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(199, 100);  // gap = 99 < 100

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(199, 299, range2, minSeek, MAX_SIZE);

        assertTrue(merged);
        assertEquals(299, combined.getLength());
    }

    @Test
    public void testMergeExactlyAtMaxSize() {
        // Combined size exactly equals maxSize - should merge
        int maxSize = 400;
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(100, 300);  // total = 400

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(100, 400, range2, MIN_SEEK, maxSize);

        assertTrue(merged);
        assertEquals(400, combined.getLength());
    }

    @Test
    public void testMergeJustAboveMaxSize() {
        // Combined size is maxSize + 1, should NOT merge
        int maxSize = 400;
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(100, 301);  // total = 401 > 400

        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range1);
        boolean merged = combined.merge(100, 401, range2, MIN_SEEK, maxSize);

        assertFalse(merged);
    }

    @Test
    public void testUnderlyingListIsUnmodifiable() {
        FileRange range = FileRange.createFileRange(0, 100);
        BmcCombinedFileRange combined = new BmcCombinedFileRange(0, 100, range);

        List<FileRange> underlying = combined.getUnderlying();
        try {
            underlying.add(FileRange.createFileRange(200, 100));
            // If we reach here, the list is not unmodifiable
            assertTrue("Expected UnsupportedOperationException", false);
        } catch (UnsupportedOperationException e) {
            // Expected
        }
    }

    @Test
    public void testToString() {
        FileRange range = FileRange.createFileRange(100, 500);
        BmcCombinedFileRange combined = new BmcCombinedFileRange(100, 600, range);

        String str = combined.toString();
        assertNotNull(str);
        assertTrue(str.contains("offset"));
        assertTrue(str.contains("length"));
    }
}
