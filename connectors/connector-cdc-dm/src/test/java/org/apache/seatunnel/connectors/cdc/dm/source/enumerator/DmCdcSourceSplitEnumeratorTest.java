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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.event.SnapshotSplitFinishedEvent;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmCdcSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests of the enumerator's split lifecycle with a recording context. They pin the third
 * review round:
 *
 * <ul>
 *   <li>P1-1: a fresh job delivers the incremental split exactly once — the restore fallback
 *       must not fire on fresh starts.
 *   <li>P1-2: on restore, snapshot splits recorded as "assigned" wait for the engine's
 *       addSplitsBack (the authoritative return); only orphans (never handed back) are
 *       re-queued, each split keeps a single assignment.
 * </ul>
 */
class DmCdcSourceSplitEnumeratorTest {

    private static DmTableMeta table() {
        return new DmTableMeta(
                "eco_ods",
                "t_order",
                Collections.singletonList(
                        new DmTableMeta.ColumnMeta("id", "BIGINT", 8, 19, 0, false, null, null)),
                Collections.singletonList("id"));
    }

    private static DmCdcSourceConfig config(Map<String, Object> extra) {
        Map<String, Object> map = new HashMap<>(extra);
        map.put("url", "jdbc:dm://test:5236");
        map.put("username", "u");
        map.put("password", "p");
        map.put("table-names", Collections.singletonList("eco_ods.t_order"));
        return DmCdcSourceConfig.from(ReadonlyConfig.fromMap(map));
    }

    private static DmSnapshotSplit snapshotSplit(String id, int chunkIndex) {
        DmSnapshotSplit split =
                new DmSnapshotSplit(table(), chunkIndex, "id", BigDecimal.ONE, BigDecimal.TEN, true);
        // splitId is table:chunkIndex; a distinct id needs a distinct constructor shortcut, so
        // the callers below build different chunk indices instead of mutating the id
        return split;
    }

    /** Recording implementation of the enumerator context. */
    private static final class RecordingContext
            implements SourceSplitEnumerator.Context<DmCdcSplit> {
        final Set<Integer> readers = new HashSet<>();
        final List<String> log = new ArrayList<>();

        @Override
        public int currentParallelism() {
            return Math.max(1, readers.size());
        }

        @Override
        public Set<Integer> registeredReaders() {
            return readers;
        }

        @Override
        public void assignSplit(int subtaskId, List<DmCdcSplit> splits) {
            for (DmCdcSplit split : splits) {
                StringBuilder entry =
                        new StringBuilder("assign:")
                                .append(subtaskId)
                                .append(':')
                                .append(split.splitId())
                                .append(':')
                                .append(split.getKind());
                if (split.getKind() == DmCdcSplit.SplitKind.INCREMENTAL) {
                    entry.append(':').append(((DmIncrementalSplit) split).getCurrentScn());
                }
                log.add(entry.toString());
            }
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            log.add("nomore:" + subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            log.add("send:" + subtaskId);
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }

        long count(String prefix) {
            return log.stream().filter(entry -> entry.startsWith(prefix)).count();
        }

        long incrementalAssignments() {
            return log.stream().filter(entry -> entry.contains(":INCREMENTAL")).count();
        }
    }

    // ------------------------------------------------------------------
    // P1-1: the incremental split is delivered exactly once on a fresh start
    // ------------------------------------------------------------------

    @Test
    void freshStartDeliversIncrementalSplitExactlyOnce() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra), Collections.singletonList(table()), context, null);

        enumerator.run();
        // later lifecycle calls must not deliver a second (stale) incremental split
        enumerator.registerReader(0);
        enumerator.handleSplitRequest(0);
        enumerator.handleSourceEvent(0, new SnapshotSplitFinishedEvent(Collections.emptyList(), null));

        assertEquals(1, context.incrementalAssignments());
        assertTrue(
                context.log.stream()
                        .anyMatch(e -> e.startsWith("assign:0:dm-logminer-incremental")));
    }

    @Test
    void freshStartWithNoReaderAtRunDeliversOnceWhenReaderRegisters() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra), Collections.singletonList(table()), context, null);

        // reader not registered yet: the split is parked, nothing assigned
        enumerator.run();
        assertEquals(0, context.incrementalAssignments());

        // the reader registers and picks it up — and no second copy from later requests
        enumerator.registerReader(0);
        context.readers.add(0);
        enumerator.handleSplitRequest(0);
        assertEquals(1, context.incrementalAssignments());
    }

    // ------------------------------------------------------------------
    // restore paths
    // ------------------------------------------------------------------

    @Test
    void restoreWaitsForAddSplitsBackBeforeAssigning() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);

        DmCdcEnumeratorState state =
                new DmCdcEnumeratorState(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptySet(),
                        true,
                        1000L,
                        90000L,
                        0);
        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra), Collections.singletonList(table()), context, state);

        // engine contract order: addSplitsBack hands the checkpointed reader split back first
        DmIncrementalSplit checkpointed =
                new DmIncrementalSplit(Collections.singletonList(table()), 95000L);
        enumerator.addSplitsBack(Collections.singletonList(checkpointed), 0);
        // then run() — the fallback must NOT fire because the split came back
        enumerator.run();

        assertEquals(1, context.incrementalAssignments());
        // the delivered split is the checkpointed one at SCN 95000 (not the fallback 90000)
        List<String> incrementals = assignedIncrementals(context);
        assertEquals(1, incrementals.size());
        assertEquals("0:dm-logminer-incremental:INCREMENTAL:95000", incrementals.get(0));
    }

    @Test
    void restoreFallbackFiresOnlyWhenNothingCameBack() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);

        DmCdcEnumeratorState state =
                new DmCdcEnumeratorState(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptySet(),
                        true,
                        1000L,
                        90000L,
                        0);
        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra), Collections.singletonList(table()), context, state);

        // nothing is handed back (the reader split was lost before being checkpointed):
        // run() alone must produce exactly one fallback delivery from the last delivered SCN
        enumerator.run();
        assertEquals(1, context.incrementalAssignments());
        assertTrue(
                context.log.stream()
                        .anyMatch(e -> e.startsWith("assign:0:dm-logminer-incremental")));
    }

    // ------------------------------------------------------------------
    // P1-2: snapshot split lifecycle on restore
    // ------------------------------------------------------------------

    private DmCdcEnumeratorState snapshotRestoreState(DmSnapshotSplit pending, DmSnapshotSplit assigned) {
        return new DmCdcEnumeratorState(
                Collections.singletonList(pending),
                assigned == null
                        ? Collections.emptyList()
                        : Collections.singletonList(assigned),
                new HashSet<>(Collections.singletonList("finished:0")),
                false,
                1000L,
                -1L,
                -1);
    }

    @Test
    void restoreSnapshotSplitsReturnedByEngineAreAssignedOnce() throws Exception {
        DmSnapshotSplit pending = snapshotSplit("p", 0);
        DmSnapshotSplit assigned = snapshotSplit("a", 1);
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        snapshotRestoreState(pending, assigned));

        // engine contract: the reader's copy of the assigned split comes back BEFORE run()
        enumerator.addSplitsBack(Collections.singletonList(assigned), 0);
        enumerator.run();

        // each of the two splits was assigned exactly once (no duplicate copies anywhere)
        assertEquals(1, context.count("assign:0:" + pending.splitId()));
        assertEquals(1, context.count("assign:0:" + assigned.splitId()));

        // finishing both splits switches to the incremental phase, again exactly once
        for (DmSnapshotSplit delivery : enumerator.snapshotState(1L).getAssignedSnapshotSplits()) {
            enumerator.handleSourceEvent(0, new SnapshotSplitFinishedEvent(
                    Collections.singletonList(delivery.splitId()), delivery.deliveryId()));
        }
        assertEquals(1, context.incrementalAssignments());
    }

    @Test
    void restoreOrphanSnapshotSplitsAreRequeuedOnceAtRunEnd() throws Exception {
        DmSnapshotSplit pending = snapshotSplit("p", 0);
        DmSnapshotSplit assigned = snapshotSplit("a", 1);
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        snapshotRestoreState(pending, assigned));

        // the engine never hands the assigned split back (its finish event was lost in the
        // crash): run() re-queues it exactly once as an orphan fallback
        enumerator.run();
        assertEquals(1, context.count("assign:0:" + pending.splitId()));
        assertEquals(1, context.count("assign:0:" + assigned.splitId()));
    }

    // ------------------------------------------------------------------
    // restore timing variants (third review round P0-2)
    // ------------------------------------------------------------------

    private static DmCdcEnumeratorState incrementalRestoreState(long startScn, long deliveredScn, int subtask) {
        return new DmCdcEnumeratorState(
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.emptySet(),
                true,
                startScn,
                deliveredScn,
                subtask);
    }

    @Test
    void restoreAddSplitsBackAfterRunUsesTheNewerCheckpoin() throws Exception {
        // run() fired BEFORE the engine returned the reader's split: the fallback is delivered
        // first (SCN 90000), then the late addSplitsBack carries the newer checkpoint (95000)
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        context.readers.add(1);

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        incrementalRestoreState(1000L, 90000L, 0));
        enumerator.run();
        assertEquals(1, context.incrementalAssignments());

        // the late return comes from ANOTHER subtask but must be routed to the subtask that
        // is already mining (in-place replacement, never a second stream)
        DmIncrementalSplit checkpointed =
                new DmIncrementalSplit(Collections.singletonList(table()), 95000L);
        enumerator.addSplitsBack(Collections.singletonList(checkpointed), 1);

        List<String> incrementalAssigns = assignedIncrementals(context);
        assertEquals(2, incrementalAssigns.size());
        // both deliveries went to the same mining subtask 0, last one at the newer SCN
        assertTrue(incrementalAssigns.stream().allMatch(a -> a.startsWith("0:dm-logminer-incremental")));
        assertEquals("0:dm-logminer-incremental:INCREMENTAL:95000", incrementalAssigns.get(1));
    }

    @Test
    void restoreAddSplitsBackAfterRunWithStaleStateIsAbsorbed() throws Exception {
        // the late return is at or behind the delivered fallback position: absorb it, the
        // mining reader already covers that state — no assignment, no second stream
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        context.readers.add(1);

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        incrementalRestoreState(1000L, 90000L, 0));
        enumerator.run();
        assertEquals(1, context.incrementalAssignments());

        DmIncrementalSplit stale =
                new DmIncrementalSplit(Collections.singletonList(table()), 85000L);
        enumerator.addSplitsBack(Collections.singletonList(stale), 1);
        assertEquals(1, context.incrementalAssignments());
    }

    @Test
    void restoreWithChangedParallelismRoutesToARegisteredSubtask() throws Exception {
        // the restored mining subtask (3) no longer exists in a shrunk job {0, 1}
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        context.readers.add(1);

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        incrementalRestoreState(1000L, 90000L, 3));
        enumerator.run();
        List<String> incrementalAssigns = assignedIncrementals(context);
        assertEquals(1, incrementalAssigns.size());
        int target = Integer.parseInt(incrementalAssigns.get(0).split(":")[0]);
        assertTrue(target == 0 || target == 1, "fallback must land on a registered subtask");
    }

    @Test
    void registerReaderFlushesPendingSnapshotSplitsWhenNoReaderExistedAtRun() throws Exception {
        // readers register AFTER run() (some engine versions): the snapshot splits stranded in
        // pendingSplits must be flushed on registration instead of idling both sides forever
        DmSnapshotSplit pending = snapshotSplit("p", 0);
        Map<String, Object> extra = new HashMap<>();
        extra.put("startup.mode", "SCN");
        extra.put("startup.scn", 100L);
        RecordingContext context = new RecordingContext();

        DmCdcSourceSplitEnumerator enumerator =
                new DmCdcSourceSplitEnumerator(
                        config(extra),
                        Collections.singletonList(table()),
                        context,
                        snapshotRestoreState(pending, null));
        // run with zero readers: nothing can be assigned yet
        enumerator.run();
        assertEquals(0, context.count("assign:0:" + pending.splitId()));

        context.readers.add(0);
        enumerator.registerReader(0);
        assertEquals(1, context.count("assign:0:" + pending.splitId()));
    }

    private static List<String> assignedIncrementals(RecordingContext context) {
        List<String> result = new ArrayList<>();
        for (String entry : context.log) {
            // normalize "assign:<subtask>:<splitId>:<kind>" plus the recorded SCN trail
            if (entry.contains(":INCREMENTAL")) {
                result.add(entry.replace("assign:", ""));
            }
        }
        return result;
    }

    @Test
    void lateSnapshotReturnAndCompletionCannotOverwriteNewOwner() throws Exception {
        DmSnapshotSplit pending = snapshotSplit("p", 0);
        DmSnapshotSplit old = snapshotSplit("a", 1);
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        DmCdcSourceSplitEnumerator enumerator = new DmCdcSourceSplitEnumerator(
                config(Collections.emptyMap()), Collections.singletonList(table()), context,
                snapshotRestoreState(pending, old));
        enumerator.run();
        context.readers.add(1);
        enumerator.addSplitsBack(Collections.singletonList(old), 1);
        enumerator.handleSourceEvent(1, new SnapshotSplitFinishedEvent(
                Collections.singletonList(old.splitId()), old.deliveryId()));
        assertEquals(0, context.count("assign:1:" + old.splitId()));
        assertEquals(2, enumerator.snapshotState(2).getAssignedSnapshotSplits().size());
        assertEquals(Collections.singleton("finished:0"), enumerator.snapshotState(2).getFinishedSplitIds());
    }

    @Test
    void schemaChangeCannotResumeCheckpoint() throws Exception {
        RecordingContext context = new RecordingContext();
        context.readers.add(0);
        DmCdcSourceSplitEnumerator enumerator = new DmCdcSourceSplitEnumerator(
                config(Collections.emptyMap()), Collections.singletonList(table()), context,
                incrementalRestoreState(100, 200, 0));
        DmCdcEnumeratorState state = enumerator.snapshotState(1);
        state.verifyTables(Collections.singletonList(table()));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> state.verifyTables(Collections.emptyList()));
        DmTableMeta changed = new DmTableMeta("eco_ods", "t_order", Collections.singletonList(
                new DmTableMeta.ColumnMeta("id", "VARCHAR", 8, 0, 0, false, null, null)),
                Collections.singletonList("id"));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> state.verifyTables(Collections.singletonList(changed)));
    }
}
