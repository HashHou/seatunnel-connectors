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

package org.apache.seatunnel.connectors.cdc.dm.source.enumerator;

import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for the checkpoint restore bugs found in review (P0-4):
 *
 * <ul>
 *   <li>the enumerator state must survive Java serialization with the assigned splits, the
 *       active incremental SCN and the mining subtask, so restoring never replays the whole
 *       incremental phase from the initial SCN;
 *   <li>the incremental split must snapshot its CURRENT (advanced) SCN, not the start SCN.
 * </ul>
 */
class DmCdcEnumeratorStateTest {

    private DmTableMeta table() {
        return new DmTableMeta(
                "eco_ods",
                "t_order",
                Collections.singletonList(
                        new DmTableMeta.ColumnMeta("id", "BIGINT", 8, 19, 0, false, null, null)),
                Collections.singletonList("id"));
    }

    @Test
    void incrementalSplitStateCarriesAdvancedScn() {
        DmIncrementalSplit split = new DmIncrementalSplit(Collections.singletonList(table()), 10000L);
        split.advanceTo(50000L);
        split.advanceTo(40000L); // must never move backwards
        assertEquals(50000L, split.getCurrentScn());
        DmIncrementalSplit state = split.asState();
        assertEquals(50000L, state.getStartScn());
        assertEquals(50000L, state.getCurrentScn());
    }

    @Test
    void enumeratorStateSurvivesSerialization() throws IOException, ClassNotFoundException {
        DmSnapshotSplit assigned =
                new DmSnapshotSplit(table(), 3, "id", BigDecimal.ONE, BigDecimal.TEN, false);
        DmSnapshotSplit pending =
                new DmSnapshotSplit(table(), 4, "id", BigDecimal.TEN, BigDecimal.valueOf(20), true);
        DmCdcEnumeratorState state =
                new DmCdcEnumeratorState(
                        Collections.singletonList(pending),
                        Collections.singletonList(assigned),
                        new HashSet<>(Arrays.asList("eco_ods.t_order:0")),
                        true,
                        10000L, // initial incremental SCN
                        90000L, // active (assignment) SCN
                        1);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(state);
        }
        DmCdcEnumeratorState restored;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (DmCdcEnumeratorState) in.readObject();
        }
        assertTrue(restored.isIncrementalPhase());
        assertEquals(10000L, restored.getIncrementalStartScn());
        assertEquals(90000L, restored.getActiveIncrementalScn());
        assertEquals(1, restored.getMiningSubtask());
        assertEquals(1, restored.getPendingSnapshotSplits().size());
        assertEquals(1, restored.getAssignedSnapshotSplits().size());
        assertEquals(assigned.splitId(), restored.getAssignedSnapshotSplits().get(0).splitId());
        assertEquals(pending.splitId(), restored.getPendingSnapshotSplits().get(0).splitId());
        assertTrue(restored.getFinishedSplitIds().contains("eco_ods.t_order:0"));
    }
}
