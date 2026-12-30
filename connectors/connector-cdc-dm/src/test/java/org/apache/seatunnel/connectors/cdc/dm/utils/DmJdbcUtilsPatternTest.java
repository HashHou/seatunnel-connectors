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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the table-name wildcard matching used by table discovery. Matching must be
 * case-insensitive on both sides (quoted lower-case tables of a CASE_SENSITIVE=Y instance, or a
 * CASE_SENSITIVE=N instance storing unquoted identifiers in lower case).
 */
class DmJdbcUtilsPatternTest {

    @Test
    void exactMatchIgnoresCase() {
        assertTrue(DmJdbcUtils.matches("ECO_ODS.T_ORDER", "ECO_ODS.T_ORDER"));
        assertTrue(DmJdbcUtils.matches("eco_ods.t_order", "eco_ods.t_order"));
        // the user may write either case
        assertTrue(DmJdbcUtils.matches("eco_ods.t_order", "ECO_ODS.T_ORDER"));
        assertTrue(DmJdbcUtils.matches("ECO_ODS.T_ORDER", "eco_ods.t_order"));
    }

    @Test
    void noWildcardMeansFullMatch() {
        assertFalse(DmJdbcUtils.matches("ECO_ODS.T_ORDER", "ECO_ODS.T_ORDER_ITEM"));
        assertFalse(DmJdbcUtils.matches("ECO_ODS", "ECO_ODS.T_ORDER"));
    }

    @Test
    void percentWildcardMatchesAnySequence() {
        assertTrue(DmJdbcUtils.matches("ECO_ODS.%", "ECO_ODS.T_ORDER"));
        assertTrue(DmJdbcUtils.matches("ECO_ODS.T_%", "ECO_ODS.T_ORDER"));
        assertTrue(DmJdbcUtils.matches("%.t_order", "eco_ods.t_order"));
        assertFalse(DmJdbcUtils.matches("ECO_DWD.%", "ECO_ODS.T_ORDER"));
        assertFalse(DmJdbcUtils.matches("ECO_ODS.T_ORDER_1", "ECO_ODS.T_ORDER"));
    }

    @Test
    void underscoreIsALiteralNotAWildcard() {
        // '%' is the only wildcard; '_' stays literal, escaped in the pushed-down LIKE
        assertFalse(DmJdbcUtils.matches("T_ORDER", "TXORDER"));
    }

    @Test
    void likePatternEscapesRegexAndLikeMetacharacters() {
        // ESCAPE '/': '_' becomes literal '/_', the escape char itself becomes '//'
        assertEquals("T/_ORDER", DmJdbcUtils.toLikePattern("T_ORDER"));
        assertEquals("A//B", DmJdbcUtils.toLikePattern("A/B"));
        assertEquals("T%X", DmJdbcUtils.toLikePattern("T%X"));
    }

    @Test
    void likePatternIsUpperCasedByTheCallerForCaseInsensitivePushDown() {
        // 'eco_ods.%' escapes to 'eco/_ods.%'; the caller upper-cases it for the UPPer() column
        String like = DmJdbcUtils.toLikePattern("eco_ods.%").toUpperCase();
        assertEquals("ECO/_ODS.%", like);
    }
}
