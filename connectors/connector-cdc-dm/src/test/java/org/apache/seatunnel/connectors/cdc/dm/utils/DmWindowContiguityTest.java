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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the mining window contiguity check (review P1-3): a hole inside a window must fail
 * the job instead of silently skipping a log range; overlaps are tolerated with a warning.
 */
class DmWindowContiguityTest {

    @Test
    void contiguousWindowPasses() {
        List<DmJdbcUtils.ArchivedLog> window =
                Arrays.asList(
                        new DmJdbcUtils.ArchivedLog("a1.log", 100, 200),
                        new DmJdbcUtils.ArchivedLog("a2.log", 200, 300),
                        new DmJdbcUtils.ArchivedLog("a3.log", 300, 400));
        assertDoesNotThrow(() -> DmJdbcUtils.checkWindowContiguity(window));
    }

    @Test
    void singleFileWindowPasses() {
        assertDoesNotThrow(
                () ->
                        DmJdbcUtils.checkWindowContiguity(
                                Collections.singletonList(
                                        new DmJdbcUtils.ArchivedLog("a1.log", 100, 200))));
    }

    @Test
    void holeInsideWindowFailsTheJob() {
        // the middle file was removed: 200..300 is silently missing between a1 and a3
        List<DmJdbcUtils.ArchivedLog> window =
                Arrays.asList(
                        new DmJdbcUtils.ArchivedLog("a1.log", 100, 200),
                        new DmJdbcUtils.ArchivedLog("a3.log", 300, 400));
        IOException error =
                assertThrows(
                        IOException.class, () -> DmJdbcUtils.checkWindowContiguity(window));
        assertTrue(error.getMessage().contains("gap"), error.getMessage());
        assertTrue(error.getMessage().contains("a1.log"), error.getMessage());
        assertTrue(error.getMessage().contains("a3.log"), error.getMessage());
    }

    @Test
    void overlappingWindowDoesNotFail() {
        // overlaps produce duplicate rows, absorbed by the at-least-once sink — warn only
        List<DmJdbcUtils.ArchivedLog> window =
                Arrays.asList(
                        new DmJdbcUtils.ArchivedLog("a1.log", 100, 200),
                        new DmJdbcUtils.ArchivedLog("a2.log", 150, 300));
        assertDoesNotThrow(() -> DmJdbcUtils.checkWindowContiguity(window));
    }
}
