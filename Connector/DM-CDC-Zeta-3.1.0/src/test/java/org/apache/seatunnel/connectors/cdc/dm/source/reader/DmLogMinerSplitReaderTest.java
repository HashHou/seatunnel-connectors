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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Unit tests of the LogMiner reader's transaction buffering and position management, driven by
 * a faked mining ResultSet (JDK proxy). They pin the behaviours of the second review round:
 *
 * <ul>
 *   <li>P0-1: committing a transaction that fills the emit limit must NOT finish the window —
 *       the rows behind the limit are not skipped (exactly the 1024-row regression).
 *   <li>P0-2/P0-3: readScn advances even while an old transaction is uncommitted; the XID
 *       buffer survives across windows, is never re-mined during normal operation, and a
 *       transaction spanning many windows is flushed completely by its late COMMIT.
 * </ul>
 */
class DmLogMinerSplitReaderTest {

    // ------------------------------------------------------------------
    // fixtures
    // ------------------------------------------------------------------

    private static DmTableMeta table() {
        return new DmTableMeta(
                "eco_ods",
                "t_order",
                Arrays.asList(
                        new DmTableMeta.ColumnMeta("id", "BIGINT", 8, 19, 0, false, null, null),
                        new DmTableMeta.ColumnMeta("name", "VARCHAR", 50, 50, 0, true, null, null)),
                Collections.singletonList("id"));
    }

    private static DmLogMinerSplitReader reader(Map<String, Object> extra) {
        Map<String, Object> map = new HashMap<>(extra);
        map.put("url", "jdbc:dm://test:5236");
        map.put("username", "u");
        map.put("password", "p");
        map.put("table-names", Collections.singletonList("eco_ods.t_order"));
        DmCdcSourceConfig config = DmCdcSourceConfig.from(ReadonlyConfig.fromMap(map));
        DmIncrementalSplit split =
                new DmIncrementalSplit(Collections.singletonList(table()), 100L);
        DmLogMinerSplitReader r = new DmLogMinerSplitReader(config, split);
        r.fillTableBlocks();
        return r;
    }

    /** faked mined row: SCN/XID + mined redo (c7, c9) and undo (c8, c10) column values. */
    private static Map<String, Object> row(
            long scn,
            int opCode,
            String operation,
            String xid,
            String redoId,
            String undoId,
            String redoName,
            String undoName) {
        Map<String, Object> row = new HashMap<>();
        row.put("SCN", scn);
        row.put("OPERATION_CODE", opCode);
        row.put("OPERATION", operation);
        row.put("XID", xid);
        row.put("SEG_OWNER", operation.equals("COMMIT") || operation.equals("ROLLBACK") ? null : "eco_ods");
        row.put("TABLE_NAME", "t_order");
        row.put("c7", redoId);
        row.put("c8", undoId);
        row.put("c9", redoName);
        row.put("c10", undoName);
        return row;
    }

    private static Map<String, Object> insert(long scn, String xid, String id, String name) {
        return row(scn, 1, "INSERT", xid, id, id, name, name);
    }

    private static Map<String, Object> update(
            long scn, String xid, String redoId, String undoId, String name) {
        return row(scn, 3, "UPDATE", xid, redoId, undoId, name, name);
    }

    private static Map<String, Object> commit(long scn, String xid) {
        return row(scn, 7, "COMMIT", xid, null, null, null, null);
    }

    private static Map<String, Object> rollback(long scn, String xid) {
        return row(scn, 7, "ROLLBACK", xid, null, null, null, null);
    }

    private static ResultSet fakeResultSet(List<Map<String, Object>> rows) {
        AtomicInteger pos = new AtomicInteger(-1);
        InvocationHandler handler =
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("next".equals(name)) {
                        return pos.incrementAndGet() < rows.size();
                    }
                    Map<String, Object> current =
                            pos.get() >= 0 && pos.get() < rows.size() ? rows.get(pos.get()) : null;
                    if ("getLong".equals(name)) {
                        Object v = current == null ? null : current.get((String) args[0]);
                        return v == null ? 0L : ((Number) v).longValue();
                    }
                    if ("getInt".equals(name)) {
                        Object v = current == null ? null : current.get((String) args[0]);
                        return v == null ? 0 : ((Number) v).intValue();
                    }
                    if ("getString".equals(name)) {
                        Object v =
                                args[0] instanceof Integer
                                        ? (current == null ? null : current.get("c" + args[0]))
                                        : (current == null ? null : current.get((String) args[0]));
                        return v == null ? null : String.valueOf(v);
                    }
                    if ("isClosed".equals(name)) {
                        return Boolean.FALSE;
                    }
                    if ("close".equals(name)) {
                        return null;
                    }
                    Class<?> rt = method.getReturnType();
                    if (rt == boolean.class) {
                        return Boolean.FALSE;
                    }
                    if (rt == int.class) {
                        return 0;
                    }
                    if (rt == long.class) {
                        return 0L;
                    }
                    return null;
                };
        return (ResultSet)
                Proxy.newProxyInstance(
                        ResultSet.class.getClassLoader(), new Class<?>[] {ResultSet.class}, handler);
    }

    private static final class RecordingCollector implements Collector<SeaTunnelRow> {
        final List<SeaTunnelRow> rows = new ArrayList<>();
        final List<String> traces = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
            traces.add(record.getTableId() + "|" + record.getRowKind().shortString());
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    // ------------------------------------------------------------------
    // P0-1: emit-limit control flow
    // ------------------------------------------------------------------

    @Test
    void commitExactlyAtEmitLimitKeepsResultSetOpen() throws Exception {
        // transaction A = 1024 rows; the COMMIT flush hits the limit exactly at the boundary;
        // transaction B sits BEHIND it in the same result set and must not be lost
        List<Map<String, Object>> rows = new ArrayList<>();
        for (int i = 0; i < DmLogMinerSplitReader.ROWS_PER_POLL; i++) {
            rows.add(insert(1000 + i, "A", String.valueOf(i), "row" + i));
        }
        rows.add(commit(9999, "A"));
        rows.add(insert(10000, "B", "500", "b1"));
        rows.add(insert(10001, "B", "501", "b2"));
        rows.add(commit(10002, "B"));

        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();

        int first = reader.emitRows(collector, DmLogMinerSplitReader.ROWS_PER_POLL);
        assertEquals(DmLogMinerSplitReader.ROWS_PER_POLL, first);
        // the result set is NOT exhausted: the window must not be finished, B still waits
        assertFalse(reader.isResultSetExhaustedForTest());

        int second = reader.emitRows(collector, DmLogMinerSplitReader.ROWS_PER_POLL);
        assertEquals(2, second);
        assertTrue(reader.isResultSetExhaustedForTest());

        assertEquals(DmLogMinerSplitReader.ROWS_PER_POLL + 2, collector.rows.size());
        // both transactions landed, in commit order (A before B)
        assertEquals("0", String.valueOf(collector.rows.get(0).getField(0)));
        assertEquals("500", String.valueOf(collector.rows.get(DmLogMinerSplitReader.ROWS_PER_POLL).getField(0)));
        assertEquals("501", String.valueOf(collector.rows.get(DmLogMinerSplitReader.ROWS_PER_POLL + 1).getField(0)));
    }

    @Test
    void directModeCountsRowsWithoutCommit() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("logminer.transaction-mode", "DIRECT");
        extra.put("logminer.options", "2130");
        List<Map<String, Object>> rows =
                Arrays.asList(
                        insert(1000, "A", "1", "a"),
                        insert(1001, "A", "2", "b"),
                        insert(1002, "A", "3", "c"));
        DmLogMinerSplitReader reader = reader(extra);
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(3, emitted);
        assertTrue(reader.isResultSetExhaustedForTest());
        assertEquals(3, collector.rows.size());
        assertTrue(collector.traces.stream().allMatch(t -> t.endsWith("|+I")));
    }

    // ------------------------------------------------------------------
    // P0-2/P0-3: buffer across windows, no re-mining, readScn/safeScn
    // ------------------------------------------------------------------

    @Test
    void bufferedTransactionSurvivesAcrossWindowsUntilLateCommit() throws Exception {
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        RecordingCollector collector = new RecordingCollector();

        // window 1: three rows of an uncommitted transaction, readScn advances to 2000
        reader.bufferRow(1000, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {1L, "a"});
        reader.bufferRow(1001, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {2L, "b"});
        reader.bufferRow(1002, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {3L, "c"});
        reader.advanceWindowForTest(2000L);

        // readScn moved on; safeScn is pinned at the earliest pending row
        assertEquals(2000L, reader.getReadScnForTest());
        assertEquals(1000L, reader.getSplit().getCurrentScn());

        // window 2..N: no re-mining ever happens (rows with scn < readScn are filtered in SQL),
        // new rows of the SAME transaction keep appending to the same buffer — no duplicates
        reader.bufferRow(2001, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {4L, "d"});
        assertEquals(4L, reader.getBufferedRowCountForTest());
        reader.advanceWindowForTest(3000L);
        reader.bufferRow(3001, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {5L, "e"});
        assertEquals(5L, reader.getBufferedRowCountForTest());

        // the commit arrives many windows later — everything buffered is flushed in order
        int emitted = reader.applyTransactionEnd("T1", true, collector);
        assertEquals(5, emitted);
        assertEquals(0L, reader.getBufferedRowCountForTest());
        assertEquals(5, collector.rows.size());
        // after the flush the safe position moves up to readScn
        reader.advanceWindowForTest(4000L);
        assertEquals(4000L, reader.getSplit().getCurrentScn());
        assertEquals(4000L, reader.getReadScnForTest());
    }

    @Test
    void checkpointWithPendingTransactionRestoresBeforeItsFirstRow() throws Exception {
        // safeScn (== the split's currentScn, what the checkpoint serializes) must sit at the
        // earliest unfinished transaction's first row, so a restore re-mines it completely
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.bufferRow(1500, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {1L, "a"});
        reader.bufferRow(2400, "T2", "eco_ods.t_order", RowKind.INSERT, new Object[] {2L, "b"});
        reader.advanceWindowForTest(3000L);
        assertEquals(1500L, reader.getSplit().getCurrentScn());
        assertEquals(1500L, reader.getSplit().asState().getCurrentScn());
    }

    @Test
    void transactionSpanningManyWindowsIsNotLost() throws Exception {
        // review scenario P0-3: the COMMIT sits in file 21 while the transaction started in
        // file 1 — the XID buffer keeps the rows, readScn keeps advancing, the late COMMIT
        // flushes all of them; nothing is re-mined on the way. The row SCNs follow the real
        // window layout: window N covers ((N-1)*10000, N*10000], so its row SCN must be
        // inside that range (matches the production filter "WHERE SCN >= readScn").
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        RecordingCollector collector = new RecordingCollector();
        for (int window = 1; window <= 21; window++) {
            long rowScn = (window - 1) * 10_000L + 1001L;
            reader.bufferRow(
                    rowScn,
                    "TX",
                    "eco_ods.t_order",
                    RowKind.INSERT,
                    new Object[] {(long) window, "n" + window});
            reader.advanceWindowForTest(10_000L * window);
            // readScn advances every window, safeScn stays pinned at the first pending row
            assertEquals(1001L, reader.getSplit().getCurrentScn());
        }
        assertEquals(21L, reader.getBufferedRowCountForTest());
        assertEquals(210_000L, reader.getReadScnForTest());
        int emitted = reader.applyTransactionEnd("TX", true, collector);
        assertEquals(21, emitted);
    }

    @Test
    void rolledBackTransactionBuffersNothingOut() throws Exception {
        List<Map<String, Object>> rows =
                Arrays.asList(
                        insert(1000, "R1", "1", "a"),
                        insert(1001, "R1", "2", "b"),
                        rollback(1002, "R1"));
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(0, emitted);
        assertTrue(collector.rows.isEmpty());
        assertEquals(0L, reader.getBufferedRowCountForTest());
        assertTrue(reader.isResultSetExhaustedForTest());
    }

    @Test
    void concurrentTransactionsFlushInCommitOrder() throws Exception {
        List<Map<String, Object>> rows =
                Arrays.asList(
                        insert(1000, "A", "1", "a1"),
                        insert(1001, "B", "2", "b1"),
                        insert(1002, "A", "3", "a2"),
                        insert(1003, "B", "4", "b2"),
                        commit(1004, "B"),
                        commit(1005, "A"));
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(4, emitted);
        // B commits first, so its rows are emitted before A's rows
        assertEquals("b1", String.valueOf(collector.rows.get(0).getField(1)));
        assertEquals("b2", String.valueOf(collector.rows.get(1).getField(1)));
        assertEquals("a1", String.valueOf(collector.rows.get(2).getField(1)));
        assertEquals("a2", String.valueOf(collector.rows.get(3).getField(1)));
    }

    @Test
    void bufferedRowCountLimitFailsTheJob() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("logminer.max-buffered-rows", 5L);
        DmLogMinerSplitReader reader = reader(extra);
        for (int i = 0; i < 5; i++) {
            reader.bufferRow(
                    1000 + i, "T1", "eco_ods.t_order", RowKind.INSERT, new Object[] {(long) i, "n"});
        }
        assertThrows(
                IOException.class,
                () ->
                        reader.bufferRow(
                                2000,
                                "T1",
                                "eco_ods.t_order",
                                RowKind.INSERT,
                                new Object[] {99L, "x"}));
    }

    // ------------------------------------------------------------------
    // UPDATE semantics
    // ------------------------------------------------------------------

    @Test
    void primaryKeyChangeEmitsDeleteAndInsert() throws Exception {
        // UPDATE ... SET id = 200 WHERE id = 100: REDO id != UNDO id → -D(old) + +I(new)
        List<Map<String, Object>> rows =
                Arrays.asList(update(1000, "A", "200", "100", "zhang"), commit(1001, "A"));
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(2, emitted);
        assertEquals("-D|+I", String.join("|", kindTraces(collector)));
        assertEquals(100L, collector.rows.get(0).getField(0));
        assertEquals(200L, collector.rows.get(1).getField(0));
    }

    @Test
    void normalUpdateEmitsUpdateAfter() throws Exception {
        List<Map<String, Object>> rows =
                Arrays.asList(update(1000, "A", "100", "100", "renamed"), commit(1001, "A"));
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(1, emitted);
        assertEquals("+U", collector.rows.get(0).getRowKind().shortString());
        assertEquals("renamed", collector.rows.get(0).getField(1));
    }

    @Test
    void rowsOfUncapturedTablesAreIgnored() throws Exception {
        Map<String, Object> other = row(1000, 1, "INSERT", "X", "1", "1", "n", "n");
        other.put("TABLE_NAME", "t_other");
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(Collections.singletonList(other)));
        RecordingCollector collector = new RecordingCollector();
        int emitted = reader.emitRows(collector, 100);
        assertEquals(0, emitted);
        assertTrue(collector.rows.isEmpty());
        assertTrue(reader.isResultSetExhaustedForTest());
    }

    @Test
    void minedValuesAreConvertedToTypedFields() throws Exception {
        List<Map<String, Object>> rows =
                Arrays.asList(insert(1000, "A", "42", "hello"), commit(1001, "A"));
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.injectMiningResultSetForTest(fakeResultSet(rows));
        RecordingCollector collector = new RecordingCollector();
        reader.emitRows(collector, 100);
        // BIGINT column parsed to Long, VARCHAR stays String
        assertEquals(42L, collector.rows.get(0).getField(0));
        assertEquals("hello", collector.rows.get(0).getField(1));
    }

    // ------------------------------------------------------------------
    // ordered pending index + byte budget + stall guard (third review round)
    // ------------------------------------------------------------------

    @Test
    void minPendingScnIndexTracksCommitsAndRollbacksExactly() throws Exception {
        // interleaved transactions, head moves and commits: the O(log n) index must agree
        // with the actual firstScn of the remaining buffered transactions at every step
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.bufferRow(500, "A", "eco_ods.t_order", RowKind.INSERT, new Object[] {1L, "a"});
        reader.bufferRow(100, "B", "eco_ods.t_order", RowKind.INSERT, new Object[] {2L, "b"});
        // B's row is OLDER than A's: the head must move to 100 and the index follow it
        assertEquals(100L, reader.minPendingScn());
        reader.bufferRow(300, "B", "eco_ods.t_order", RowKind.INSERT, new Object[] {3L, "b2"});
        assertEquals(100L, reader.minPendingScn());
        // rolling back B leaves A as the only pending transaction
        reader.applyTransactionEnd("B", false, null);
        assertEquals(500L, reader.minPendingScn());
        // committing A empties the buffer
        reader.applyTransactionEnd("A", true, new RecordingCollector());
        assertEquals(-1L, reader.minPendingScn());
    }

    @Test
    void minPendingScnStaysFastAndCorrectUnderLoad() throws Exception {
        // 10k concurrent open transactions with 10 rows each: every bufferRow updates the
        // pending head — the ordered index keeps this O(log n) instead of a full scan
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        RecordingCollector sink = new RecordingCollector();
        for (long i = 0; i < 10_000; i++) {
            for (long r = 0; r < 10; r++) {
                reader.bufferRow(
                        i * 100 + r, "TX" + i, "eco_ods.t_order", RowKind.INSERT, new Object[] {i, "x"});
            }
            // the head must always be the very first buffered row (transaction 0)
            assertEquals(0L, reader.minPendingScn());
        }
        assertEquals(100_000L, reader.getBufferedRowCountForTest());
        // flush the odd transactions: the head keeps pointing at TX0 (the very first row)
        for (long i = 1; i < 10_000; i += 2) {
            reader.applyTransactionEnd("TX" + i, true, sink);
            assertEquals(0L, reader.minPendingScn());
        }
        // TX0 committed: the head moves to the next remaining transaction (TX2, head 200)
        reader.applyTransactionEnd("TX0", true, sink);
        assertEquals(200L, reader.minPendingScn());
        // draining the remaining even transactions empties the buffer completely
        for (long i = 2; i < 10_000; i += 2) {
            reader.applyTransactionEnd("TX" + i, true, sink);
        }
        assertEquals(-1L, reader.minPendingScn());
        assertEquals(100_000L, sink.rows.size());
        // every transaction's own budget accounting returned to zero
        assertEquals(0L, reader.getBufferedBytesForTest());
    }

    @Test
    void bufferedByteBudgetFailsTheJobForWideRows() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put("logminer.max-buffered-bytes", 2_000L); // tiny budget for the test
        DmLogMinerSplitReader reader = reader(extra);
        // each row carries a ~4KB string: far below the default 1M row cap
        char[] payload = new char[2048];
        java.util.Arrays.fill(payload, 'x');
        String wide = new String(payload);
        int buffered = 0;
        try {
            for (int i = 0; i < 100; i++) {
                reader.bufferRow(
                        1000 + i, "W", "eco_ods.t_order", RowKind.INSERT, new Object[] {1L, wide});
                buffered++;
            }
        } catch (IOException expected) {
            // the byte budget tripped well before 100 rows
            assertTrue(buffered < 100, "byte budget should trip for wide rows");
            assertTrue(reader.getBufferedBytesForTest() > 2_000L);
            return;
        }
        throw new AssertionError("expected the byte budget to fail the job");
    }

    @Test
    void nonAdvancingWindowFailsTheJob() throws Exception {
        // overlapping/duplicated archives that produce a window end at or behind readScn
        // must fail the job loudly instead of mining the same range forever
        DmLogMinerSplitReader reader = reader(Collections.emptyMap());
        reader.advanceWindowForTest(10_000L);
        assertThrows(
                IOException.class, () -> reader.advanceWindowForTest(10_000L));
        assertThrows(IOException.class, () -> reader.advanceWindowForTest(5_000L));
    }

    private static List<String> kindTraces(RecordingCollector collector) {
        List<String> kinds = new ArrayList<>();
        for (SeaTunnelRow row : collector.rows) {
            kinds.add(row.getRowKind().shortString());
        }
        return kinds;
    }

    @Test
    void partialRollbackAndStableOrder() throws Exception {
        DmLogMinerSplitReader r = reader(Collections.emptyMap());
        Map<String, Object> undone = insert(102, "X", "2", "discard");
        undone.put("ROLL_BACK", 1);
        r.injectMiningResultSetForTest(fakeResultSet(java.util.Arrays.asList(
                insert(101, "X", "1", "keep"), undone, commit(103, "X"))));
        RecordingCollector out = new RecordingCollector();
        assertEquals(1, r.emitRows(out, 10));
        assertEquals(1L, out.rows.get(0).getField(0));
        assertTrue(r.buildMiningSql().contains("ORDER BY SCN, RBASQN, RBABLK, RBABYTE"));
    }

    @Test
    void boundedCommitKeepsSafePositionUntilLastRow() throws Exception {
        DmLogMinerSplitReader r = reader(Collections.emptyMap());
        for (int i = 0; i < 5; i++) {
            r.bufferRow(101 + i, "X", "t", RowKind.INSERT, new Object[] {i});
        }
        r.advanceWindowForTest(200);
        r.injectMiningResultSetForTest(fakeResultSet(Collections.singletonList(commit(201, "X"))));
        RecordingCollector out = new RecordingCollector();
        assertEquals(2, r.emitRows(out, 2));
        assertEquals(101, r.getSplit().asState().getCurrentScn());
        assertEquals(2, r.emitRows(out, 2));
        assertEquals(101, r.getSplit().asState().getCurrentScn());
        assertEquals(1, r.emitRows(out, 2));
        assertEquals(200, r.getSplit().getCurrentScn());
        for (int i = 0; i < 5; i++) assertEquals(i, out.rows.get(i).getField(0));
    }

    @Test
    void rejectMissingXidAndUnsupportedOperations() throws Exception {
        DmLogMinerSplitReader r = reader(Collections.emptyMap());
        assertThrows(IOException.class, () -> r.bufferRow(100, null, "t", RowKind.INSERT, new Object[0]));
        r.injectMiningResultSetForTest(fakeResultSet(Collections.singletonList(
                row(102, 255, "UNSUPPORTED", "X", null, null, null, null))));
        assertThrows(IOException.class, () -> r.emitRows(new RecordingCollector(), 10));
        r.injectMiningResultSetForTest(fakeResultSet(java.util.Arrays.asList(
                insert(103, "X", "1", "a"), row(104, 38, "XA_COMMIT", "X", null, null, null, null))));
        assertThrows(IOException.class, () -> r.emitRows(new RecordingCollector(), 10));
    }

    @Test
    void scanLimitYieldsEvenWhenNothingCommitted() throws Exception {
        DmLogMinerSplitReader r = reader(Collections.singletonMap("poll.max-scanned-rows", 1));
        r.injectMiningResultSetForTest(fakeResultSet(java.util.Arrays.asList(
                insert(101, "X", "1", "keep"), commit(102, "X"))));
        RecordingCollector out = new RecordingCollector();
        assertEquals(0, r.emitRows(out, 10));
        assertFalse(r.isResultSetExhaustedForTest());
        assertEquals(1, r.emitRows(out, 10));
        assertThrows(IllegalArgumentException.class,
                () -> reader(Collections.singletonMap("logminer.max-columns-per-query", 9)));
    }

    private static <T> T jdbc(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    @Test
    void pollUsesTwoFilesAndBoundsTheMinedResult() throws Exception {
        DmLogMinerSplitReader r = reader(Collections.emptyMap());
        List<String> calls = new ArrayList<>();
        AtomicInteger cursor = new AtomicInteger();
        ResultSet files = jdbc(ResultSet.class, (p, m, args) -> {
            switch (m.getName()) {
                case "next": return cursor.incrementAndGet() <= 2;
                case "getLong":
                    int column = (int) args[0];
                    if (column == 4) return (long) cursor.get();
                    return cursor.get() * 100L + (column == 3 ? 99 : 0);
                case "getString": return "file" + cursor.get();
                case "wasNull": return false;
                default: return null;
            }
        });
        ResultSet changes = fakeResultSet(java.util.Arrays.asList(
                insert(199, "X", "1", "hello"), commit(299, "X")));
        Map<Integer, Object> binds = new HashMap<>();
        java.sql.Connection connection = jdbc(java.sql.Connection.class, (p, m, args) -> {
            if (m.getName().equals("prepareCall")) {
                calls.add((String) args[0]);
                return jdbc(java.sql.CallableStatement.class,
                        (s, method, a2) -> method.getName().equals("execute") ? Boolean.TRUE : null);
            }
            if (!m.getName().equals("prepareStatement")) return null;
            boolean archive = args[0].toString().contains("V$ARCHIVED_LOG");
            return jdbc(java.sql.PreparedStatement.class, (s, method, a2) -> {
                if (method.getName().equals("executeQuery")) return archive ? files : changes;
                if (!archive && method.getName().startsWith("set") && a2.length == 2) {
                    binds.put((Integer) a2[0], a2[1]);
                }
                return null;
            });
        });
        java.lang.reflect.Field field = DmLogMinerSplitReader.class.getDeclaredField("connection");
        field.setAccessible(true);
        field.set(r, connection);
        RecordingCollector out = new RecordingCollector();
        r.poll(out);
        assertEquals(1, out.rows.size());
        assertEquals(300L, r.getSplit().getCurrentScn());
        assertEquals(100L, binds.get(1));
        assertEquals(300L, binds.get(2));
        assertEquals("eco_ods.t_order", binds.get(3));
        assertTrue(calls.get(0).contains("NEW"));
        assertTrue(calls.get(1).contains("ADDFILE"));
        assertTrue(calls.get(2).contains("START_LOGMNR"));
        assertTrue(calls.get(3).contains("END_LOGMNR"));
    }

    @Test
    void unsupportedLobFailsBeforeSnapshot() {
        DmTableMeta lob = new DmTableMeta("s", "t", Collections.singletonList(
                new DmTableMeta.ColumnMeta("body", "CLOB", 0, 0, 0, true, null, null)),
                Collections.emptyList());
        assertThrows(IllegalArgumentException.class, () ->
                org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils.validateCaptureTables(
                        Collections.singletonList(lob), 1000));
    }

    @Test
    void idleReaderStopsRequestingAfterNoMoreSplits() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        org.apache.seatunnel.api.source.SourceReader.Context ctx =
                jdbc(org.apache.seatunnel.api.source.SourceReader.Context.class, (p, m, args) -> {
                    if ("sendSplitRequest".equals(m.getName())) requests.incrementAndGet();
                    return null;
                });
        DmCdcSourceReader idle = new DmCdcSourceReader(null, ctx);
        idle.handleNoMoreSplits();
        idle.pollNext(new RecordingCollector());
        assertEquals(0, requests.get());
    }

    @Test
    void catalogPathMatchesSnapshotAndIncrementalTableIds() throws Exception {
        DmTableMeta meta = table();
        String path = meta.toCatalogTable().getTablePath().getFullName();
        assertEquals("eco_ods.t_order", path);
        assertEquals(meta.qualifiedName(), path);
        DmLogMinerSplitReader r = reader(Collections.emptyMap());
        r.injectMiningResultSetForTest(fakeResultSet(java.util.Arrays.asList(
                insert(101, "X", "1", "name"), commit(102, "X"))));
        RecordingCollector out = new RecordingCollector();
        assertEquals(1, r.emitRows(out, 10));
        assertEquals(path, out.rows.get(0).getTableId());
    }
}
