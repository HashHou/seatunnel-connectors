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

package org.apache.seatunnel.connectors.cdc.dm.utils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the pure mining-window builder (third review round P1-2): duplicated archive files
 * (multi-destination archiving), fully-contained files, covering-file selection, the max-based
 * window end and the gap error.
 */
class DmWindowBuildTest {

    private static DmJdbcUtils.ArchivedLog log(String name, long first, long next) {
        return new DmJdbcUtils.ArchivedLog(name, first, next);
    }

    @Test
    void contiguousWindowStartsAtCoveringFile() throws Exception {
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(log("a1", 100, 200), log("a2", 200, 300), log("a3", 300, 400));
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(archives, 250, 20);
        assertEquals(2, window.size());
        assertEquals("a2", window.get(0).name);
        assertEquals(400L, DmJdbcUtils.windowEndScn(window));
    }

    @Test
    void maxFilesLimitsTheWindowSize() throws Exception {
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(
                        log("a1", 100, 200),
                        log("a2", 200, 300),
                        log("a3", 300, 400),
                        log("a4", 400, 500));
        assertEquals(2, DmJdbcUtils.buildWindow(archives, 150, 2).size());
        assertEquals(3, DmJdbcUtils.buildWindow(archives, 150, 3).size());
    }

    @Test
    void exactRangeDuplicatesAreDropped() throws Exception {
        // local + remote archive destinations list the SAME segment twice
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(
                        log("a1.local", 100, 200),
                        log("a1.remote", 100, 200),
                        log("a2", 200, 300));
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(archives, 150, 20);
        assertEquals(2, window.size());
        assertEquals("a1.local", window.get(0).name);
        assertEquals("a2", window.get(1).name);
    }

    @Test
    void fullyContainedFileIsDroppedSoThePositionNeverStalls() throws Exception {
        // a1 covers 100..500 and a re-archived subset covers 200..300: without containment
        // handling the naive "last file's end" rule would end the window at 300 and re-mine
        // forever
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(log("a1", 100, 500), log("a2", 200, 300), log("a3", 500, 600));
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(archives, 250, 20);
        assertEquals(2, window.size());
        assertEquals("a1", window.get(0).name);
        assertEquals("a3", window.get(1).name);
        assertEquals(600L, DmJdbcUtils.windowEndScn(window));
    }

    @Test
    void partialOverlapKeepsBothFilesButEndsAtMax() throws Exception {
        // a2 partially overlaps a1's tail (both carry fresh records): keep both, the end is
        // the max next-change so the read position still moves forward
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(log("a1", 100, 500), log("a2", 400, 900));
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(archives, 250, 20);
        assertEquals(2, window.size());
        assertEquals(900L, DmJdbcUtils.windowEndScn(window));
    }

    @Test
    void fromScnAheadOfEveryArchiveReturnsEmpty() throws Exception {
        List<DmJdbcUtils.ArchivedLog> archives =
                Collections.singletonList(log("a1", 100, 200));
        assertTrue(DmJdbcUtils.buildWindow(archives, 500, 20).isEmpty());
        assertTrue(DmJdbcUtils.buildWindow(new ArrayList<>(), 500, 20).isEmpty());
    }

    @Test
    void fromScnBeforeEveryArchiveStartsAtTheOldestFile() throws Exception {
        // e.g. a restored SCN older than every kept archive: mine what still exists
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(log("a1", 100, 200), log("a2", 200, 300));
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(archives, 50, 20);
        assertEquals(2, window.size());
        assertEquals("a1", window.get(0).name);
    }

    @Test
    void innerGapFailsTheJob() {
        List<DmJdbcUtils.ArchivedLog> archives =
                Arrays.asList(log("a1", 100, 200), log("a3", 300, 400));
        IOException error =
                assertThrows(IOException.class, () -> DmJdbcUtils.buildWindow(archives, 150, 20));
        assertTrue(error.getMessage().contains("gap"));
    }

    @Test
    void sameScnStartAcrossFilesIsNotAGap() throws Exception {
        // zero-length or start-equal archives are legal adjacency, not a hole
        List<DmJdbcUtils.ArchivedLog> archives = Arrays.asList(log("a1", 100, 200), log("a2", 200, 300));
        assertEquals(2, DmJdbcUtils.buildWindow(archives, 150, 20).size());
    }

    @Test
    void rawBoundarySemanticsAndMissingSequence() throws IOException {
        DmJdbcUtils.ArchivedLog first = DmJdbcUtils.ArchivedLog.fromDatabase("a", 100, 199, 1, true);
        DmJdbcUtils.ArchivedLog next = DmJdbcUtils.ArchivedLog.fromDatabase("b", 200, 300, 2, false);
        assertEquals(200, first.nextChange);
        assertEquals(300, next.nextChange);
        DmJdbcUtils.checkWindowContiguity(Arrays.asList(first, next));
        assertThrows(IOException.class, () -> DmJdbcUtils.checkWindowContiguity(Arrays.asList(first,
                DmJdbcUtils.ArchivedLog.fromDatabase("c", 200, 299, 3, true))));
        assertThrows(IOException.class,
                () -> DmJdbcUtils.ArchivedLog.fromDatabase("d", 200, Long.MAX_VALUE, 4, true));
    }
}
