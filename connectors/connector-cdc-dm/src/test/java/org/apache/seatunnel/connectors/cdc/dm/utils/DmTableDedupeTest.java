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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Tests of the table-discovery deduplication (third review round P1-3): patterns matching the
 * same table must load it once; case-only-different tables must be rejected.
 */
class DmTableDedupeTest {

    @Test
    void overlappingPatternsLoadTheTableOnce() {
        List<String[]> matched =
                Arrays.asList(
                        new String[] {"SYSDBA", "T_USER"},
                        new String[] {"SYSDBA", "T_ORDER"},
                        new String[] {"SYSDBA", "T_USER"}); // matched by both patterns
        List<String[]> unique = DmJdbcUtils.dedupeMatchedTables(matched);
        assertEquals(2, unique.size());
        assertEquals("T_USER", unique.get(0)[1]);
        assertEquals("T_ORDER", unique.get(1)[1]);
    }

    @Test
    void duplicateLowercaseTablesCollapseToTheRealName() {
        // CASE_SENSITIVE=Y instance with quoted lower-case tables, patterns typed differently
        List<String[]> matched =
                Arrays.asList(
                        new String[] {"eco_ods", "t_order"},
                        new String[] {"eco_ods", "t_order"});
        List<String[]> unique = DmJdbcUtils.dedupeMatchedTables(matched);
        assertEquals(1, unique.size());
        assertEquals("eco_ods.t_order", unique.get(0)[0] + "." + unique.get(0)[1]);
    }

    @Test
    void caseOnlyDifferentTablesAreRejected() {
        // two DISTINCT tables that share the upper-case key would collide in the mining map
        List<String[]> matched =
                Arrays.asList(
                        new String[] {"SYSDBA", "T_USER"},
                        new String[] {"SYSDBA", "t_user"});
        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, () -> DmJdbcUtils.dedupeMatchedTables(matched));
        // the message points at the ambiguous pair so the user can narrow the patterns
        assertEquals(true, error.getMessage().contains("T_USER") && error.getMessage().contains("t_user"));
    }

    @Test
    void stableOrderIsPreserved() {
        List<String[]> matched = new ArrayList<>();
        matched.add(new String[] {"S", "B"});
        matched.add(new String[] {"S", "A"});
        matched.add(new String[] {"S", "B"});
        matched.add(new String[] {"S", "C"});
        List<String[]> unique = DmJdbcUtils.dedupeMatchedTables(matched);
        assertEquals(3, unique.size());
        assertEquals("B", unique.get(0)[1]);
        assertEquals("A", unique.get(1)[1]);
        assertEquals("C", unique.get(2)[1]);
    }
}
