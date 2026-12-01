/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileRange;

import java.io.EOFException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Utility methods for vectored read operations.
 *
 * <p>This class provides stateless utility methods for:</p>
 * <ul>
 *   <li>Validating file ranges (bounds checking, overlap detection)</li>
 *   <li>Sorting ranges by offset</li>
 *   <li>Determining if ranges are disjoint (far apart)</li>
 *   <li>Merging close ranges to reduce HTTP requests</li>
 * </ul>
 *
 * <p>All methods are thread-safe as they operate only on input parameters.</p>
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class BmcVectoredReadUtils {

    /**
     * Maximum number of ranges allowed per vectored read request.
     * This prevents resource exhaustion from excessive range processing.
     */
    public static final int MAX_RANGES_PER_REQUEST =
            VectoredReadContext.DEFAULT_MAX_RANGES_PER_REQUEST;

    /**
     * Validates and sorts file ranges by offset.
     *
     * <p>Validations performed:</p>
     * <ul>
     *   <li>No null ranges in the list</li>
     *   <li>All offsets are non-negative</li>
     *   <li>All lengths are positive</li>
     *   <li>All ranges are within file bounds (offset + length &lt;= fileLength)</li>
     *   <li>No overlapping ranges</li>
     * </ul>
     *
     * @param input the list of file ranges to validate and sort
     * @param fileLength the total length of the file
     * @return a new list containing the same ranges sorted by offset
     * @throws IllegalArgumentException if input contains null ranges, negative offsets,
     *         non-positive lengths, or overlapping ranges
     * @throws EOFException if any range extends beyond file bounds
     */
    public static List<? extends FileRange> validateAndSortRanges(
            List<? extends FileRange> input,
            long fileLength) throws EOFException {

        return validateAndSortRanges(input, fileLength, MAX_RANGES_PER_REQUEST);
    }

    /**
     * Validates and sorts file ranges using the configured request range limit.
     *
     * @param input the list of file ranges to validate and sort
     * @param fileLength the total length of the file
     * @param maxRangesPerRequest maximum logical ranges accepted in this request
     * @return a new list containing the same ranges sorted by offset
     * @throws IllegalArgumentException if the configured limit is invalid or is exceeded
     * @throws EOFException if any range extends beyond file bounds
     */
    public static List<? extends FileRange> validateAndSortRanges(
            List<? extends FileRange> input,
            long fileLength,
            int maxRangesPerRequest) throws EOFException {

        if (input == null || input.isEmpty()) {
            LOG.debug("Empty or null range list provided");
            return Collections.emptyList();
        }

        // Validate range count to prevent resource exhaustion
        if (maxRangesPerRequest <= 0) {
            throw new IllegalArgumentException(
                    "maxRangesPerRequest must be positive, got: " + maxRangesPerRequest);
        }
        if (input.size() > maxRangesPerRequest) {
            throw new IllegalArgumentException(
                    "Too many ranges: " + input.size()
                            + " exceeds configured maximum of " + maxRangesPerRequest);
        }

        LOG.debug("Validating and sorting {} ranges for file of length {}", input.size(), fileLength);

        // Sort by offset
        List<? extends FileRange> sorted = input.stream()
                .sorted(Comparator.comparingLong(FileRange::getOffset))
                .collect(Collectors.toList());

        // Validate each range and check for overlaps
        FileRange prev = null;
        for (FileRange range : sorted) {
            validateRange(range, fileLength);
            if (prev != null) {
                checkNoOverlap(prev, range);
            }
            prev = range;
        }

        LOG.debug("Validation complete, {} ranges are valid", sorted.size());
        return sorted;
    }

    /**
     * Validates a single file range.
     * Exception types match the Hadoop {@code VectoredReadUtils.validateRangeRequest}
     * contract so that Hadoop's {@code AbstractContractVectoredReadTest} passes.
     *
     * @param range the range to validate
     * @param fileLength the total length of the file
     * @throws NullPointerException if the range is null
     * @throws IllegalArgumentException if the range length is negative
     * @throws EOFException if the range offset is negative or the range extends beyond file bounds
     */
    public static void validateRange(FileRange range, long fileLength) throws EOFException {
        if (range == null) {
            // Hadoop spec: null range raises NullPointerException.
            throw new NullPointerException("FileRange is null");
        }

        long offset = range.getOffset();
        int length = range.getLength();

        // Hadoop spec: length < 0 raises IllegalArgumentException; length == 0 is allowed.
        if (length < 0) {
            throw new IllegalArgumentException(
                    "FileRange length is negative, got: " + length);
        }

        // Hadoop spec: negative offset raises EOFException (not IllegalArgumentException).
        if (offset < 0) {
            throw new EOFException(
                    "FileRange offset is negative, got: " + offset);
        }

        // Check by subtraction: offset + length may overflow before an EOF comparison.
        if (offset > fileLength || length > fileLength - offset) {
            throw new EOFException(String.format(
                    "FileRange at offset %d with length %d extends beyond file length %d",
                    offset, length, fileLength));
        }
    }

    /**
     * Checks that two consecutive (sorted) ranges do not overlap.
     *
     * @param prev the previous range (lower offset)
     * @param current the current range (higher offset)
     * @throws IllegalArgumentException if ranges overlap
     */
    public static void checkNoOverlap(FileRange prev, FileRange current) {
        long prevEnd = prev.getOffset() + prev.getLength();
        long currentStart = current.getOffset();

        if (prevEnd > currentStart) {
            throw new IllegalArgumentException(String.format(
                    "FileRanges overlap: [%d, %d) and [%d, %d)",
                    prev.getOffset(), prevEnd,
                    currentStart, currentStart + current.getLength()));
        }
    }

    /**
     * Determines if sorted ranges are disjoint (gaps between all consecutive ranges
     * are at least minimumSeek bytes).
     *
     * <p>Disjoint ranges should be read in parallel without merging, as the gaps
     * between them are large enough that merging would waste bandwidth.</p>
     *
     * @param sortedRanges the ranges sorted by offset
     * @param minimumSeek the minimum gap threshold
     * @return true if all gaps are &gt;= minimumSeek, false if any gap is smaller
     */
    public static boolean isOrderedDisjoint(
            List<? extends FileRange> sortedRanges,
            int minimumSeek) {

        if (sortedRanges == null || sortedRanges.size() <= 1) {
            return true;
        }

        FileRange prev = null;
        for (FileRange range : sortedRanges) {
            if (prev != null) {
                long prevEnd = prev.getOffset() + prev.getLength();
                long gap = range.getOffset() - prevEnd;
                if (gap < minimumSeek) {
                    LOG.debug("Ranges not disjoint: gap {} < minimumSeek {} between ranges at {} and {}",
                            gap, minimumSeek, prev.getOffset(), range.getOffset());
                    return false;
                }
            }
            prev = range;
        }

        LOG.debug("All {} ranges are disjoint with minimumSeek {}", sortedRanges.size(), minimumSeek);
        return true;
    }

    /**
     * Merges sorted ranges that are close together into combined ranges.
     *
     * <p>Two ranges are merged if:</p>
     * <ul>
     *   <li>The gap between them is less than minimumSeek</li>
     *   <li>The combined size would not exceed maxSize</li>
     * </ul>
     *
     * <p>This optimization reduces the number of HTTP GET requests by fetching
     * nearby ranges in a single request, even if some gap bytes are wasted.</p>
     *
     * @param sortedRanges the ranges sorted by offset
     * @param minimumSeek minimum gap to avoid merging (ranges with gap &lt; minimumSeek may be merged)
     * @param maxSize maximum size of a combined range
     * @return list of combined ranges (may be smaller than input if merging occurred)
     */
    public static List<BmcCombinedFileRange> mergeSortedRanges(
            List<? extends FileRange> sortedRanges,
            int minimumSeek,
            int maxSize) {

        if (sortedRanges == null || sortedRanges.isEmpty()) {
            return Collections.emptyList();
        }

        LOG.debug("Merging {} ranges with minimumSeek={}, maxSize={}",
                sortedRanges.size(), minimumSeek, maxSize);

        List<BmcCombinedFileRange> result = new ArrayList<>();
        BmcCombinedFileRange current = null;

        for (FileRange range : sortedRanges) {
            long offset = range.getOffset();
            long end = offset + range.getLength();

            if (current == null) {
                // First range - create new combined range
                current = new BmcCombinedFileRange(offset, end, range);
                result.add(current);
            } else if (!current.merge(offset, end, range, minimumSeek, maxSize)) {
                // Could not merge - create new combined range
                current = new BmcCombinedFileRange(offset, end, range);
                result.add(current);
            }
            // If merge succeeded, range was added to current combined range
        }

        int mergedCount = sortedRanges.size() - result.size();
        if (mergedCount > 0) {
            LOG.debug("Merged {} ranges into {} combined ranges ({} ranges eliminated)",
                    sortedRanges.size(), result.size(), mergedCount);
        } else {
            LOG.debug("No ranges merged, {} combined ranges", result.size());
        }

        return result;
    }

    /**
     * Calculates the total gap bytes (wasted bandwidth) across all combined ranges.
     *
     * @param combinedRanges the list of combined ranges
     * @return total gap bytes
     */
    public static long calculateTotalGapBytes(List<BmcCombinedFileRange> combinedRanges) {
        if (combinedRanges == null || combinedRanges.isEmpty()) {
            return 0;
        }

        return combinedRanges.stream()
                .mapToLong(BmcCombinedFileRange::getGapBytes)
                .sum();
    }

    /**
     * Calculates the total data bytes (useful data) across all combined ranges.
     *
     * @param combinedRanges the list of combined ranges
     * @return total data bytes
     */
    public static long calculateTotalDataBytes(List<BmcCombinedFileRange> combinedRanges) {
        if (combinedRanges == null || combinedRanges.isEmpty()) {
            return 0;
        }

        return combinedRanges.stream()
                .mapToLong(BmcCombinedFileRange::getDataSize)
                .sum();
    }
}
