/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.cdc.dm.source.reader;

import org.apache.seatunnel.connectors.cdc.dm.source.reader.DmSnapshotSplitReader;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests of the snapshot chunk predicate.
 *
 * <p>Review finding P0-1: the last chunk used to have no lower bound, so it re-read the rows of
 * all previous chunks (double counting). These tests pin the fixed shapes:
 *
 * <ul>
 *   <li>normal chunk: half-open range [start, end) -- no overlap with neighbours
 *   <li>last chunk: closed range [start, end] plus the NULL rows (NULL never matches a range
 *       comparison and must not be lost)
 *   <li>single chunk (no chunk column): no predicate at all
 * </ul>
 */
class DmSnapshotSplitReaderSqlTest {

    private DmTableMeta table() {
        return new DmTableMeta(
                "eco_ods",
                "t_order",
                Arrays.asList(
                        new DmTableMeta.ColumnMeta("id", "BIGINT", 8, 19, 0, false, null, null),
                        new DmTableMeta.ColumnMeta("name", "VARCHAR", 50, 50, 0, true, null, null)),
                Arrays.asList("id"));
    }

    @Test
    void normalChunkIsHalfOpen() {
        DmSnapshotSplit split =
                new DmSnapshotSplit(table(), 0, "id", new BigDecimal(1), new BigDecimal(5000), false);
        assertEquals("\"id\" >= ? AND \"id\" < ?", DmSnapshotSplitReader.buildChunkPredicate(split));
    }

    @Test
    void lastChunkHasLowerBoundAndCatchesNullKeys() {
        DmSnapshotSplit split =
                new DmSnapshotSplit(
                        table(), 9, "id", new BigDecimal(9001), new BigDecimal(10000), true);
        assertEquals(
                "(\"id\" >= ? AND \"id\" <= ? OR \"id\" IS NULL)",
                DmSnapshotSplitReader.buildChunkPredicate(split));
    }

    @Test
    void singleChunkWithoutChunkColumnHasNoPredicate() {
        DmSnapshotSplit split = new DmSnapshotSplit(table(), 0, null, null, null, true);
        assertNull(DmSnapshotSplitReader.buildChunkPredicate(split));
    }

    @Test
    void chunkBoundariesAreContiguous() {
        // mirrors DmSnapshotSplitGenerator: chunk i ends at "end", chunk i+1 starts there and
        // the last chunk closes at the max key, so [1..10000] with a step of 5000 gives
        // [1,5000) + [5000,10000] -- together they cover every key exactly once
        List<DmSnapshotSplit> chunks = new ArrayList<>();
        chunks.add(new DmSnapshotSplit(table(), 0, "id", bd(1), bd(5000), false));
        chunks.add(new DmSnapshotSplit(table(), 1, "id", bd(5000), bd(10000), true));
        BigDecimal previousEnd = chunks.get(0).getChunkEnd();
        assertEquals(previousEnd, chunks.get(1).getChunkStart());
        assertTrue(chunks.get(1).isLastChunk());
    }

    private static BigDecimal bd(long v) {
        return BigDecimal.valueOf(v);
    }
}
