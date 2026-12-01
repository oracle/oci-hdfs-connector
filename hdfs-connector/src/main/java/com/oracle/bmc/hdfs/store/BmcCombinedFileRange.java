/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import lombok.Getter;
import lombok.ToString;
import org.apache.hadoop.fs.FileRange;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Represents a combined (merged) file range that encompasses one or more underlying FileRanges.
 *
 * <p>When multiple close ranges are merged, they form a single HTTP GET request. Requested
 * bytes are streamed into each underlying range's caller-owned buffer while intervening gap
 * bytes are discarded through a bounded scratch buffer.</p>
 *
 * <h3>Example:</h3>
 * <pre>
 * Original ranges: [0-100], [150-250], [300-400]
 * With minSeek=128KB, maxSize=2MB:
 *
 * Since gaps (50 bytes each) are less than minSeek, these merge into:
 * Combined range: [0-400] with underlying ranges list containing all three
 *
 * One GET request fetches bytes 0-400, then:
 * - Bytes 0-100 go to range1's buffer
 * - Bytes 150-250 go to range2's buffer
 * - Bytes 300-400 go to range3's buffer
 * </pre>
 */
@ToString
public class BmcCombinedFileRange {

    /**
     * The starting offset of this combined range in the file.
     */
    @Getter
    private long offset;

    /**
     * The total length of this combined range (including any gaps between underlying ranges).
     */
    @Getter
    private int length;

    /**
     * The list of underlying FileRange objects that were merged into this combined range.
     * These are the original ranges requested by the caller.
     */
    private final List<FileRange> underlying;

    /**
     * The sum of actual data bytes needed (excluding gaps).
     * This is used for statistics and efficiency calculations.
     */
    @Getter
    private long dataSize;

    /**
     * Creates a new combined range starting with a single underlying range.
     *
     * @param offset the starting offset of the range
     * @param end the ending offset (exclusive) of the range
     * @param range the first underlying FileRange
     * @throws IllegalArgumentException if the range size exceeds Integer.MAX_VALUE
     */
    public BmcCombinedFileRange(long offset, long end, FileRange range) {
        long lengthLong = end - offset;
        if (lengthLong > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "Combined range size exceeds maximum: " + lengthLong + " > " + Integer.MAX_VALUE);
        }
        this.offset = offset;
        this.length = (int) lengthLong;
        this.underlying = new ArrayList<>();
        this.underlying.add(range);
        this.dataSize = range.getLength();
    }

    /**
     * Returns an unmodifiable view of the underlying ranges.
     *
     * @return list of underlying FileRange objects
     */
    public List<FileRange> getUnderlying() {
        return Collections.unmodifiableList(underlying);
    }

    /**
     * Returns the end offset (exclusive) of this combined range.
     *
     * @return offset + length
     */
    public long getEnd() {
        return offset + length;
    }

    /**
     * Calculates the number of gap bytes (bytes fetched but not needed).
     *
     * @return length - dataSize
     */
    public long getGapBytes() {
        return length - dataSize;
    }

    /**
     * Attempts to merge another range into this combined range.
     *
     * <p>Merging succeeds if:</p>
     * <ul>
     *   <li>The gap between current end and new range start is less than minSeek</li>
     *   <li>The resulting combined size would not exceed maxSize</li>
     * </ul>
     *
     * @param otherOffset the starting offset of the range to merge
     * @param otherEnd the ending offset (exclusive) of the range to merge
     * @param other the FileRange to merge
     * @param minSeek minimum gap threshold for merging (if gap {@code >=} minSeek, don't merge)
     * @param maxSize maximum allowed size for the combined range
     * @return true if the range was merged, false otherwise
     */
    public boolean merge(long otherOffset, long otherEnd, FileRange other, int minSeek, int maxSize) {
        // Calculate the gap between current end and new range start
        long gap = otherOffset - getEnd();

        // Don't merge if gap is too large (ranges are far apart)
        if (gap >= minSeek) {
            return false;
        }

        // Calculate what the new combined size would be
        long newEnd = Math.max(getEnd(), otherEnd);
        long newLength = newEnd - this.offset;

        // Don't merge if combined size would exceed maximum
        if (newLength > maxSize) {
            return false;
        }

        // Validate that newLength fits in int (should always be true if maxSize is int)
        if (newLength > Integer.MAX_VALUE) {
            return false;
        }

        // Perform the merge
        this.length = (int) newLength;
        this.underlying.add(other);
        this.dataSize += other.getLength();

        return true;
    }

    /**
     * Returns the number of underlying ranges that were merged.
     *
     * @return count of underlying ranges
     */
    public int getUnderlyingCount() {
        return underlying.size();
    }
}
