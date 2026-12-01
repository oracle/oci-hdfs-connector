/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import org.apache.hadoop.fs.FileRange;
import org.junit.Test;

import java.io.EOFException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Unit tests for {@link BmcVectoredReadUtils}.
 */
public class BmcVectoredReadUtilsTest {

    private static final long FILE_LENGTH = 10 * 1024 * 1024;  // 10 MB
    private static final int MIN_SEEK = 128 * 1024;  // 128 KB
    private static final int MAX_SIZE = 2 * 1024 * 1024;  // 2 MB

    @Test
    public void rejectsRangeEndOverflow() throws Exception {
        for (long fileLength : new long[] {4, Long.MAX_VALUE}) {
            try {
                BmcVectoredReadUtils.validateRange(
                        FileRange.createFileRange(Long.MAX_VALUE - 1, 4), fileLength);
                fail("Overflowing range must fail before planning or allocation");
            } catch (EOFException expected) {
                assertTrue(expected.getMessage().contains("beyond file length"));
            }
        }
        BmcVectoredReadUtils.validateRange(
                FileRange.createFileRange(Long.MAX_VALUE - 1, 1), Long.MAX_VALUE);
        BmcVectoredReadUtils.validateRange(
                FileRange.createFileRange(Long.MAX_VALUE, 0), Long.MAX_VALUE);
    }

    // ========== validateAndSortRanges tests ==========

    @Test
    public void testValidateAndSortRanges_emptyList() throws EOFException {
        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                Collections.emptyList(), FILE_LENGTH);
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testValidateAndSortRanges_nullList() throws EOFException {
        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                null, FILE_LENGTH);
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testValidateAndSortRanges_singleRange() throws EOFException {
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(100, 500));

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                ranges, FILE_LENGTH);

        assertEquals(1, result.size());
        assertEquals(100, result.get(0).getOffset());
        assertEquals(500, result.get(0).getLength());
    }

    @Test
    public void testValidateAndSortRanges_alreadySorted() throws EOFException {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(200, 100),
                FileRange.createFileRange(400, 100));

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                ranges, FILE_LENGTH);

        assertEquals(3, result.size());
        assertEquals(0, result.get(0).getOffset());
        assertEquals(200, result.get(1).getOffset());
        assertEquals(400, result.get(2).getOffset());
    }

    @Test
    public void testValidateAndSortRanges_unsorted() throws EOFException {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(400, 100),
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(200, 100));

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                ranges, FILE_LENGTH);

        assertEquals(3, result.size());
        assertEquals(0, result.get(0).getOffset());
        assertEquals(200, result.get(1).getOffset());
        assertEquals(400, result.get(2).getOffset());
    }

    @Test(expected = NullPointerException.class)
    public void testValidateAndSortRanges_nullRange() throws EOFException {
        // Hadoop spec: a null range element raises NullPointerException, not
        // IllegalArgumentException.
        List<FileRange> ranges = new ArrayList<>();
        ranges.add(FileRange.createFileRange(0, 100));
        ranges.add(null);

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test(expected = EOFException.class)
    public void testValidateAndSortRanges_negativeOffset() throws EOFException {
        // Hadoop spec: a negative offset raises EOFException, not
        // IllegalArgumentException.
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(-1, 100));

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test
    public void testValidateAndSortRanges_zeroLength() throws EOFException {
        // Hadoop spec: length == 0 is allowed (the validator only rejects length < 0).
        // Earlier versions of this implementation rejected zero-length ranges;
        // that was stricter than the spec and caused contract-test failures.
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(0, 0));

        List<? extends FileRange> result =
                BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);

        assertEquals(1, result.size());
        assertEquals(0, result.get(0).getLength());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateAndSortRanges_negativeLength() throws EOFException {
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(0, -1));

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test(expected = EOFException.class)
    public void testValidateAndSortRanges_exceedsFileLength() throws EOFException {
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(FILE_LENGTH - 50, 100));  // Ends 50 bytes past EOF

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateAndSortRanges_overlapping() throws EOFException {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(50, 100));  // Overlaps with first range

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test
    public void testValidateAndSortRanges_adjacentRanges() throws EOFException {
        // Adjacent ranges (no gap, no overlap) should be valid
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(100, 100));

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                ranges, FILE_LENGTH);

        assertEquals(2, result.size());
    }

    @Test
    public void testValidateAndSortRanges_atFileEnd() throws EOFException {
        // Range that ends exactly at file end
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(FILE_LENGTH - 100, 100));

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(
                ranges, FILE_LENGTH);

        assertEquals(1, result.size());
    }

    // ========== isOrderedDisjoint tests ==========

    @Test
    public void testIsOrderedDisjoint_emptyList() {
        assertTrue(BmcVectoredReadUtils.isOrderedDisjoint(Collections.emptyList(), MIN_SEEK));
    }

    @Test
    public void testIsOrderedDisjoint_singleRange() {
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(0, 100));

        assertTrue(BmcVectoredReadUtils.isOrderedDisjoint(ranges, MIN_SEEK));
    }

    @Test
    public void testIsOrderedDisjoint_farApartRanges() {
        // Ranges with gaps > MIN_SEEK
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(MIN_SEEK + 200, 100),
                FileRange.createFileRange(2 * MIN_SEEK + 400, 100));

        assertTrue(BmcVectoredReadUtils.isOrderedDisjoint(ranges, MIN_SEEK));
    }

    @Test
    public void testIsOrderedDisjoint_closeRanges() {
        // Ranges with gaps < MIN_SEEK
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(150, 100),  // gap = 50 < MIN_SEEK
                FileRange.createFileRange(300, 100));

        assertFalse(BmcVectoredReadUtils.isOrderedDisjoint(ranges, MIN_SEEK));
    }

    @Test
    public void testIsOrderedDisjoint_gapExactlyMinSeek() {
        // Gap exactly equals minSeek - should be considered disjoint
        int minSeek = 100;
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(200, 100));  // gap = 100 = minSeek

        assertTrue(BmcVectoredReadUtils.isOrderedDisjoint(ranges, minSeek));
    }

    @Test
    public void testIsOrderedDisjoint_adjacentRanges() {
        // Adjacent ranges (gap = 0) with minSeek > 0
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(100, 100));  // gap = 0 < MIN_SEEK

        assertFalse(BmcVectoredReadUtils.isOrderedDisjoint(ranges, MIN_SEEK));
    }

    @Test
    public void testIsOrderedDisjoint_zeroMinSeek() {
        // With minSeek = 0, all non-overlapping ranges are disjoint
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(100, 100));

        assertTrue(BmcVectoredReadUtils.isOrderedDisjoint(ranges, 0));
    }

    // ========== mergeSortedRanges tests ==========

    @Test
    public void testMergeSortedRanges_emptyList() {
        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                Collections.emptyList(), MIN_SEEK, MAX_SIZE);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    public void testMergeSortedRanges_singleRange() {
        List<FileRange> ranges = Collections.singletonList(
                FileRange.createFileRange(0, 100));

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        assertEquals(1, result.size());
        assertEquals(0, result.get(0).getOffset());
        assertEquals(100, result.get(0).getLength());
        assertEquals(1, result.get(0).getUnderlyingCount());
    }

    @Test
    public void testMergeSortedRanges_closeRangesMerge() {
        // Three close ranges should merge into one
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(150, 100),
                FileRange.createFileRange(300, 100));

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        assertEquals(1, result.size());
        assertEquals(0, result.get(0).getOffset());
        assertEquals(400, result.get(0).getLength());
        assertEquals(3, result.get(0).getUnderlyingCount());
    }

    @Test
    public void testMergeSortedRanges_farApartRangesNoMerge() {
        // Ranges with large gaps should not merge
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(MIN_SEEK + 200, 100),
                FileRange.createFileRange(2 * MIN_SEEK + 400, 100));

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        assertEquals(3, result.size());
        assertEquals(1, result.get(0).getUnderlyingCount());
        assertEquals(1, result.get(1).getUnderlyingCount());
        assertEquals(1, result.get(2).getUnderlyingCount());
    }

    @Test
    public void testMergeSortedRanges_partialMerge() {
        // Some ranges close, some far
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(150, 100),       // Close to first - should merge
                FileRange.createFileRange(MIN_SEEK + 500, 100),  // Far - new group
                FileRange.createFileRange(MIN_SEEK + 650, 100)); // Close to third - should merge

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        assertEquals(2, result.size());
        assertEquals(2, result.get(0).getUnderlyingCount());
        assertEquals(2, result.get(1).getUnderlyingCount());
    }

    @Test
    public void testMergeSortedRanges_maxSizeLimit() {
        // Ranges would merge but hit max size limit
        int smallMaxSize = 150;
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(100, 100));  // Would be 200 > 150

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, smallMaxSize);

        assertEquals(2, result.size());  // Not merged due to max size
    }

    @Test
    public void testMergeSortedRanges_zeroMinSeekNoMerge() {
        // With minSeek = 0, only overlapping ranges would merge, but adjacent don't
        // Since gap = 0 >= minSeek = 0, they are considered disjoint
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(100, 100));

        List<BmcCombinedFileRange> result = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, 0, MAX_SIZE);

        assertEquals(2, result.size());  // Not merged because gap >= minSeek
    }

    // ========== utility method tests ==========

    @Test
    public void testCalculateTotalGapBytes_empty() {
        long gapBytes = BmcVectoredReadUtils.calculateTotalGapBytes(Collections.emptyList());
        assertEquals(0, gapBytes);
    }

    @Test
    public void testCalculateTotalGapBytes_withGaps() {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(150, 100),  // gap = 50
                FileRange.createFileRange(300, 100)); // gap = 50

        List<BmcCombinedFileRange> combined = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        long gapBytes = BmcVectoredReadUtils.calculateTotalGapBytes(combined);
        assertEquals(100, gapBytes);  // 50 + 50
    }

    @Test
    public void testCalculateTotalDataBytes() {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 100),
                FileRange.createFileRange(150, 200),
                FileRange.createFileRange(400, 300));

        List<BmcCombinedFileRange> combined = BmcVectoredReadUtils.mergeSortedRanges(
                ranges, MIN_SEEK, MAX_SIZE);

        long dataBytes = BmcVectoredReadUtils.calculateTotalDataBytes(combined);
        assertEquals(600, dataBytes);  // 100 + 200 + 300
    }

    // ========== edge case tests ==========

    @Test(expected = NullPointerException.class)
    public void testValidateRange_null() throws EOFException {
        BmcVectoredReadUtils.validateRange(null, FILE_LENGTH);
    }

    @Test
    public void testCheckNoOverlap_adjacent() {
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(100, 100);

        // Should not throw - adjacent is OK
        BmcVectoredReadUtils.checkNoOverlap(range1, range2);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testCheckNoOverlap_overlapping() {
        FileRange range1 = FileRange.createFileRange(0, 100);
        FileRange range2 = FileRange.createFileRange(50, 100);

        BmcVectoredReadUtils.checkNoOverlap(range1, range2);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testValidateAndSortRanges_exceedsMaxRangeCount() throws EOFException {
        // Create more than MAX_RANGES_PER_REQUEST ranges
        List<FileRange> ranges = new ArrayList<>();
        for (int i = 0; i <= BmcVectoredReadUtils.MAX_RANGES_PER_REQUEST; i++) {
            ranges.add(FileRange.createFileRange(i * 100, 50));
        }

        BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
    }

    @Test
    public void testValidateAndSortRanges_atMaxRangeCount() throws EOFException {
        // Create exactly MAX_RANGES_PER_REQUEST ranges - should succeed
        List<FileRange> ranges = new ArrayList<>();
        for (int i = 0; i < BmcVectoredReadUtils.MAX_RANGES_PER_REQUEST; i++) {
            ranges.add(FileRange.createFileRange(i * 100, 50));
        }

        List<? extends FileRange> result = BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH);
        assertEquals(BmcVectoredReadUtils.MAX_RANGES_PER_REQUEST, result.size());
    }

    @Test
    public void testValidateAndSortRanges_usesConfiguredRangeLimit() throws EOFException {
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 50),
                FileRange.createFileRange(100, 50));

        try {
            BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH, 1);
            fail("Expected configured range limit to be enforced");
        } catch (IllegalArgumentException e) {
            assertTrue(e.getMessage().contains("configured maximum of 1"));
        }

        assertEquals(2,
                BmcVectoredReadUtils.validateAndSortRanges(ranges, FILE_LENGTH, 2).size());
    }
}
