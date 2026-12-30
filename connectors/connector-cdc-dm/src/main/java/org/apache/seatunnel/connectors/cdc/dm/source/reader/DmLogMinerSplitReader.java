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

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTypeMapping;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Streams changes of the captured tables by mining DM archived logs with DBMS_LOGMNR.
 *
 * <p><b>Position management (buffered mode, transaction-mode=buffered):</b> two independent
 * positions are maintained:
 *
 * <ul>
 *   <li><b>readScn</b> — how far the log has actually been read. It advances to the end of every
 *       mined window and <b>never moves backwards</b>, so the reader keeps moving forward even
 *       while old transactions are still uncommitted. Their rows stay in the XID buffer across
 *       windows until the COMMIT (or ROLLBACK) record is mined from a later window. This is why
 *       nothing is ever re-mined during normal operation — no duplicated buffering, no livelock.
 *   <li><b>safeScn</b> — the checkpoint/restore position. It is
 *       {@code min(readScn, firstScn of the earliest unfinished transaction)}: after a crash the
 *       job re-mines from there, so every unfinished buffered transaction is seen again in full.
 *       Transactions that were already flushed before the crash get replayed to the sink as
 *       duplicates — the documented at-least-once contract absorbed by idempotent sinks.
 * </ul>
 *
 * <p><b>Window handling:</b> each round loads up to {@code logminer.max-loaded-files} archived
 * logs starting at the file covering readScn; contiguity of the window is verified (an internal
 * archive gap fails the job instead of silently skipping a range). Every mined row is buffered
 * per XID; COMMIT flushes the transaction (in mining order), ROLLBACK discards it. The buffer is
 * bounded by {@code logminer.max-buffered-rows}: a runaway long transaction on the source fails
 * the job instead of exhausting the reader's heap.
 *
 * <p><b>Backpressure:</b> each poll emits at most {@link #ROWS_PER_POLL} rows and closes the
 * mining window only when its ResultSet is truly exhausted (tracked by {@link
 * #resultSetExhausted}); stopping at the limit keeps the ResultSet open so the next poll resumes
 * exactly where this one stopped — rows behind the limit are never skipped.
 *
 * <p><b>direct mode (transaction-mode=direct):</b> one archived file per session with
 * COMMITTED_DATA_ONLY, rows emitted on sight, no buffering. A transaction spanning two archived
 * files may be lost; the mode exists for memory-constrained deployments and bring-up fallback.
 *
 * <p>Mining rows are ordered by SCN and the physical redo address. The database may need
 * temporary space for sorting a large window.
 *
 * <p>Prerequisites on the DM side (verified at open time): ARCH_INI = 1, RLOG_APPEND_LOGIC = 2,
 * RLOG_LLOG_COMPRESS = 0 and the DBMS_LOGMNR system package. See sql/dm_cdc_prepare.sql.
 */
@Slf4j
public class DmLogMinerSplitReader {

    /** Rows emitted from the mining ResultSet per pollNext call, to keep checkpoints timely. */
    static final int ROWS_PER_POLL = 1024;

    private final DmCdcSourceConfig config;
    private final DmIncrementalSplit split;

    private Connection connection;
    private PreparedStatement miningStatement;
    private ResultSet miningResultSet;

    /** True when the mining ResultSet reached its natural end (all rows of the window read). */
    private boolean resultSetExhausted = false;

    /** The archived log window loaded into the current LogMiner session. */
    private DmJdbcUtils.ArchivedLog previousFile;
    private PendingTransaction draining;
    private int drainIndex;
    private List<DmJdbcUtils.ArchivedLog> currentWindow;
    private long windowFirstScn = -1L;
    private long windowLastNextScn = -1L;

    /**
     * How far the log has been read. Advances window by window, never rewinds. Not serialized:
     * after a restore it restarts from the (smaller) safeScn carried by the split.
     */
    private long readScn;

    /** table qualified name (upper case) -> its MINE_VALUE column block. */
    private final Map<String, TableBlock> tableBlocks = new HashMap<>();

    /** XID -> open transaction being buffered (buffered mode only). */
    private final Map<String, PendingTransaction> transactionBuffer = new HashMap<>();

    /**
     * firstScn -> number of pending transactions starting at that SCN. Ordered index so that
     * {@link #minPendingScn()} is O(log n) instead of a full buffer scan per buffered row.
     */
    private final java.util.NavigableMap<Long, Integer> pendingScnIndex = new java.util.TreeMap<>();

    /** Total number of rows currently buffered, guarded against maxBufferedRows. */
    private long bufferedRowCount = 0L;

    /** Estimated in-memory bytes currently buffered, guarded against maxBufferedBytes. */
    private long bufferedBytes = 0L;

    private boolean logminerSessionActive = false;

    public DmLogMinerSplitReader(DmCdcSourceConfig config, DmIncrementalSplit split) {
        this.config = config;
        this.split = split;
        this.readScn = split.getCurrentScn();
    }

    public void open() throws SQLException {
        connection = DmJdbcUtils.openConnection(config);
        // fail fast when the instance cannot be mined correctly rather than writing wrong data
        DmJdbcUtils.verifyDmParameters(connection);
        readScn = split.getCurrentScn();
        fillTableBlocks();
        log.info(
                "LogMiner reader opened: {} tables, readScn {}, mode {}, mine-value-format {}.",
                tableBlocks.size(),
                readScn,
                config.getTransactionMode(),
                config.getMineValueFormat());
    }

    /** Registers the per-table column blocks; extracted for unit testing. */
    void fillTableBlocks() {
        tableBlocks.clear();
        int tableIndex = 0;
        DmJdbcUtils.validateCaptureTables(split.getTableMetas(), config.getMaxColumns());
        for (DmTableMeta meta : split.getTableMetas()) {
            if (meta.getPrimaryKeys().isEmpty()) {
                log.warn(
                        "Captured table {} has no primary key: snapshot works, but incremental "
                                + "UPDATE/DELETE cannot be merged precisely by primary-key sinks "
                                + "(they will match more rows than changed).",
                        meta.qualifiedName());
            }
            // keys are upper-cased: matching against the mined view is case-insensitive because
            // the SEG_OWNER/TABLE_NAME case of V$LOGMNR_CONTENTS is not documented
            tableBlocks.put(meta.qualifiedName().toUpperCase(), new TableBlock(meta, tableIndex++));
        }
    }

    /**
     * Mines and emits up to {@link #ROWS_PER_POLL} rows. When the limit is reached with the
     * mining ResultSet still open, the method returns and the next poll resumes the SAME
     * ResultSet; a window is only finished (session ended, SCN advanced) after its ResultSet is
     * fully consumed.
     */
    public void poll(Collector<SeaTunnelRow> output) throws SQLException, IOException {
        if (miningResultSet == null) {
            List<DmJdbcUtils.ArchivedLog> window = loadWindow();
            if (window.isEmpty()) {
                waitForArchive();
                return;
            }
            beginMining(window);
        }
        emitRows(output, ROWS_PER_POLL);
        if (resultSetExhausted) finishWindow();
    }

    /**
     * Reads the mining ResultSet up to {@code limit} emitted rows. Sets {@link
     * #resultSetExhausted} when the ResultSet is fully consumed; stopping at the limit leaves it
     * {@code false} (unknown/unfinished).
     *
     * <p>Package-private and testable: the ResultSet can be injected via {@link
     * #injectMiningResultSetForTest(ResultSet)}.
     */
    int emitRows(Collector<SeaTunnelRow> output, int limit) throws SQLException, IOException {
        boolean buffered =
                config.getTransactionMode() == DmCdcSourceConfig.TransactionMode.BUFFERED;
        int emitted = draining == null ? 0 : drain(output, limit);
        resultSetExhausted = false;
        int scanned = 0;
        while (emitted < limit && scanned++ < config.getScanLimit()) {
            if (!miningResultSet.next()) {
                resultSetExhausted = true;
                break;
            }
            long scn = miningResultSet.getLong("SCN");
            int operationCode = miningResultSet.getInt("OPERATION_CODE");
            String operation = safeUpper(miningResultSet.getString("OPERATION"));
            String xid = miningResultSet.getString("XID");
            String segOwner = miningResultSet.getString("SEG_OWNER");
            String tableName = miningResultSet.getString("TABLE_NAME");

            boolean commit = operationCode == 7 || "COMMIT".equals(operation);
            boolean rollback = operationCode == 36 || "ROLLBACK".equals(operation);
            if (commit || rollback) {
                if (buffered) {
                    requireXid(xid, scn);
                    emitted += finishTransaction(xid, !rollback, output, limit - emitted);
                }
                continue;
            }
            if (operationCode == 38 || "XA_COMMIT".equals(operation)) {
                if (buffered && transactionBuffer.containsKey(xid)) {
                    throw new IOException("XA commit requires verified XA handling at SCN " + scn);
                }
                continue;
            }
            if (segOwner == null || tableName == null) {
                // INTERNAL / START / SEQUENCE / operations without a table: ignore
                continue;
            }
            String qualified = (segOwner + "." + tableName).toUpperCase();
            TableBlock block = tableBlocks.get(qualified);
            if (block == null) {
                continue;
            }
            if (operationCode == 255 || "UNSUPPORTED".equals(operation)) {
                throw new IOException("Unsupported DM operation on " + qualified + " at SCN " + scn);
            }
            // DM marks individual rolled-back records, including rollback to a savepoint.
            if (miningResultSet.getInt("ROLL_BACK") == 1) continue;
            switch (operationCode) {
                case 1: // INSERT
                    emitted += block.emitRow(output, RowKind.INSERT, miningResultSet, true);
                    break;
                case 2: // DELETE
                    emitted += block.emitRow(output, RowKind.DELETE, miningResultSet, false);
                    break;
                case 3: // UPDATE
                case 4: // BATCH_UPDATE
                    // a primary key change is delivered as DELETE(old) + INSERT(new)
                    emitted += block.emitUpdate(output, scn, xid, miningResultSet);
                    break;
                case 5: // DDL
                    handleDdl(qualified, scn);
                    break;
                default:
                    // START / SEQUENCE_MODIFY / XA_COMMIT variants and unsupported codes
                    break;
            }
        }
        return emitted;
    }

    /**
     * Applies a COMMIT (flush buffered rows of the transaction) or ROLLBACK (drop them). Returns
     * the number of rows emitted. Package-private for unit testing.
     */
    int applyTransactionEnd(String xid, boolean commit, Collector<SeaTunnelRow> output) {
        return finishTransaction(xid, commit, output, Integer.MAX_VALUE);
    }

    private static void requireXid(String xid, long scn) throws IOException {
        if (xid == null || xid.trim().isEmpty()) {
            throw new IOException("Missing transaction XID at SCN " + scn);
        }
    }

    private int finishTransaction(String xid, boolean commit, Collector<SeaTunnelRow> output, int limit) {
        PendingTransaction transaction = transactionBuffer.remove(xid);
        if (transaction == null) {
            // already flushed in an earlier window (replayed commit after restore) or the
            // transaction only touched uncaptured tables -- nothing to do
            return 0;
        }
        if (!commit) {
            bufferedRowCount -= transaction.rows.size();
            bufferedBytes -= transaction.bufferedBytes;
            removePendingIndex(transaction);
            refreshSafeScn();
            log.debug(
                    "Transaction {} rolled back, {} rows discarded.",
                    xid,
                    transaction.rows.size());
            return 0;
        }
        draining = transaction;
        drainIndex = 0;
        return drain(output, limit);
    }

    // Hold the pending index until every row has been collected, including across checkpoints.
    private int drain(Collector<SeaTunnelRow> output, int limit) {
        PendingTransaction transaction = draining;
        int emitted = 0;
        while (drainIndex < transaction.rows.size() && emitted < limit) {
            BufferedRow row = transaction.rows.get(drainIndex);
            SeaTunnelRow seaTunnelRow = new SeaTunnelRow(row.fields);
            seaTunnelRow.setRowKind(row.rowKind);
            seaTunnelRow.setTableId(row.tableId);
            output.collect(seaTunnelRow);
            drainIndex++;
            emitted++;
        }
        if (drainIndex < transaction.rows.size()) return emitted;
        draining = null;
        bufferedRowCount -= transaction.rows.size();
        bufferedBytes -= transaction.bufferedBytes;
        removePendingIndex(transaction);
        refreshSafeScn();
        log.debug(
                "Transaction {} committed, {} rows emitted (scn {}..{}).",
                transaction.xid,
                emitted,
                transaction.firstScn,
                transaction.lastScn);
        return emitted;
    }

    /** Buffers one parsed row into its transaction (buffered mode). Package-private for tests. */
    void bufferRow(long scn, String xid, String tableId, RowKind rowKind, Object[] fields)
            throws IOException {
        requireXid(xid, scn);
        PendingTransaction transaction = transactionBuffer.get(xid);
        boolean created = false;
        if (transaction == null) {
            transaction = new PendingTransaction(xid);
            transactionBuffer.put(xid, transaction);
            created = true;
        }
        long rowBytes = estimateRowBytes(fields);
        transaction.rows.add(new BufferedRow(scn, tableId, rowKind, fields, rowBytes));
        if (created) {
            transaction.firstScn = scn;
            transaction.lastScn = scn;
            addPendingIndex(transaction);
        } else if (scn < transaction.firstScn) {
            // a row older than everything seen so far (abnormal log order): the pending
            // index must follow the transaction's new head
            removePendingIndex(transaction);
            transaction.firstScn = scn;
            addPendingIndex(transaction);
        }
        transaction.lastScn = Math.max(transaction.lastScn, scn);
        transaction.bufferedBytes += rowBytes;
        bufferedRowCount++;
        bufferedBytes += rowBytes;
        if (bufferedRowCount > config.getMaxBufferedRows()
                || bufferedBytes > config.getMaxBufferedBytes()) {
            throw new IOException(
                    String.format(
                            "Uncommitted transaction buffer exceeded its budget: %d rows (max %d), "
                                    + "~%d MB (max %d MB). Current XID=%s starts at "
                                    + "SCN %d. An open transaction is holding the resume "
                                    + "point. Increase logminer.max-buffered-rows / max-buffered-bytes, or "
                                    + "stop the offending transaction on the source and restart the job.",
                            bufferedRowCount,
                            config.getMaxBufferedRows(),
                            bufferedBytes / (1024 * 1024),
                            config.getMaxBufferedBytes() / (1024 * 1024),
                            transaction.xid,
                            transaction.firstScn));
        }
        refreshSafeScn();
    }

    /** Rough per-row heap estimate: header + array + per-field estimates. */
    private static long estimateRowBytes(Object[] fields) {
        if (fields == null) {
            return 0L;
        }
        long bytes = 16L + 8L * fields.length; // array header + references
        for (Object field : fields) {
            if (field == null) {
                continue;
            }
            if (field instanceof String) {
                bytes += 40L + 2L * ((String) field).length();
            } else if (field instanceof byte[]) {
                bytes += 24L + ((byte[]) field).length;
            } else {
                bytes += 16L; // boxed numbers, LocalDateTime etc.
            }
        }
        return bytes;
    }

    private void addPendingIndex(PendingTransaction transaction) {
        pendingScnIndex.merge(transaction.firstScn, 1, Integer::sum);
    }

    private void removePendingIndex(PendingTransaction transaction) {
        Integer count = pendingScnIndex.get(transaction.firstScn);
        if (count == null) {
            return;
        }
        if (count <= 1) {
            pendingScnIndex.remove(transaction.firstScn);
        } else {
            pendingScnIndex.put(transaction.firstScn, count - 1);
        }
    }

    /** Smallest first SCN across all buffered (unfinished) transactions, -1 when none. */
    long minPendingScn() {
        // O(log n): the ordered index replaces a full scan of every pending transaction
        Map.Entry<Long, Integer> first = pendingScnIndex.firstEntry();
        return first == null ? -1L : first.getKey();
    }

    /**
     * Recomputes safeScn from readScn and the buffered transactions and pushes it into the split
     * (the split only ever moves forward). safeScn = min(readScn, earliest pending firstScn).
     */
    void refreshSafeScn() {
        long pending = minPendingScn();
        long safe = pending < 0 ? readScn : Math.min(pending, readScn);
        split.advanceTo(safe);
    }

    /** Advances readScn to {@code windowEnd} and refreshes safeScn. */
    private void advanceWindowEnd(long windowEnd) throws java.io.IOException {
        if (windowEnd <= readScn) {
            // overlapping/duplicated archives must never hold the read position hostage
            throw new java.io.IOException(
                    String.format(
                            "LogMiner window did not advance the read position: readScn=%d, "
                                    + "windowEnd=%d. The archived-log entries changed underneath the job "
                                    + "(duplicated or overlapping files). Check V$ARCHIVED_LOG for "
                                    + "duplicate segments on the target instance.",
                            readScn,
                            windowEnd));
        }
        readScn = windowEnd;
        refreshSafeScn();
    }

    /** Test hook: advances readScn as if a window ended at {@code windowEnd}. */
    void advanceWindowForTest(long windowEnd) throws java.io.IOException {
        advanceWindowEnd(windowEnd);
    }

    long getReadScnForTest() {
        return readScn;
    }

    long getBufferedBytesForTest() {
        return bufferedBytes;
    }

    boolean isResultSetExhaustedForTest() {
        return resultSetExhausted;
    }

    void injectMiningResultSetForTest(ResultSet resultSet) {
        this.miningResultSet = resultSet;
        this.resultSetExhausted = false;
    }

    long getBufferedRowCountForTest() {
        return bufferedRowCount;
    }

    private String safeUpper(String value) {
        return value == null ? "" : value.trim().toUpperCase();
    }

    private void handleDdl(String qualifiedTable, long scn) throws IOException {
        String message =
                String.format(
                        "DDL detected on captured table %s around SCN %d. Schema/column changes are "
                                + "not propagated by this connector; align the sink table manually "
                                + "and restart the job if the columns changed.",
                        qualifiedTable, scn);
        if (config.getDdlPolicy() == DmCdcSourceConfig.DdlPolicy.FAIL) {
            throw new IOException(message);
        }
        log.warn(message);
    }

    // ------------------------------------------------------------------
    // Mining session lifecycle (window = one or several archived logs)
    // ------------------------------------------------------------------

    /**
     * Loads the window of archived logs starting at the file that covers readScn. The window
     * contiguity (no hole between its files) is verified — a hole inside the window would
     * silently skip a log range otherwise.
     */
    private List<DmJdbcUtils.ArchivedLog> loadWindow() throws SQLException, IOException {
        long fromScn = readScn;
        int maxFiles =
                config.getTransactionMode() == DmCdcSourceConfig.TransactionMode.DIRECT
                        ? 1
                        : Math.max(1, config.getMaxLoadedFiles());
        // fetch a bounded candidate list (window + slack, so duplicated/overlapping archive
        // entries from multi-destination archiving do not starve the window)
        String sql =
                "SELECT NAME, FIRST_CHANGE#, NEXT_CHANGE#, SEQUENCE# FROM V$ARCHIVED_LOG "
                        + (config.isInclusiveEnd() ? "WHERE NEXT_CHANGE# >= ? " : "WHERE NEXT_CHANGE# > ? ")
                        + "ORDER BY FIRST_CHANGE#, NEXT_CHANGE# DESC, NAME LIMIT ?";
        List<DmJdbcUtils.ArchivedLog> candidates = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, fromScn);
            ps.setInt(2, maxFiles + 16);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long sequence = rs.getLong(4);
                    if (rs.wasNull()) throw new IOException("Archive SEQUENCE# is missing");
                    candidates.add(DmJdbcUtils.ArchivedLog.fromDatabase(rs.getString(1),
                            rs.getLong(2), rs.getLong(3), sequence, config.isInclusiveEnd()));
                }
            }
        }
        if (candidates.isEmpty()) return candidates;
        if (candidates.get(0).firstChange > fromScn) {
            throw new IOException("Archive gap: required SCN " + fromScn
                    + ", first available SCN " + candidates.get(0).firstChange);
        }
        List<DmJdbcUtils.ArchivedLog> window = DmJdbcUtils.buildWindow(candidates, fromScn, maxFiles);
        if (!window.isEmpty()) DmJdbcUtils.checkSequence(previousFile, window.get(0));
        return window;
    }

    /** Adds the whole window to one LogMiner session and opens the mining query. */
    private void beginMining(List<DmJdbcUtils.ArchivedLog> window) throws SQLException {
        long fromScn = readScn;
        boolean firstFile = true;
        for (DmJdbcUtils.ArchivedLog logFile : window) {

            try (CallableStatement add =
                    connection.prepareCall(firstFile
                            ? "CALL DBMS_LOGMNR.ADD_LOGFILE(?, DBMS_LOGMNR.\"NEW\")"
                            : "CALL DBMS_LOGMNR.ADD_LOGFILE(?, DBMS_LOGMNR.ADDFILE)")) {
                add.setString(1, logFile.name);
                add.execute();
            }
            firstFile = false;
        }
        long startScn = Math.max(fromScn - 1, window.get(0).firstChange);
        try (CallableStatement start =
                connection.prepareCall(
                        "CALL DBMS_LOGMNR.START_LOGMNR(STARTSCN=>?, ENDSCN=>0, OPTIONS=>?)")) {
            start.setLong(1, startScn);
            start.setInt(2, config.getLogminerOptions());
            start.execute();
        }
        logminerSessionActive = true;

        miningStatement = connection.prepareStatement(buildMiningSql());
        miningStatement.setFetchSize(config.getFetchSize());
        int paramIndex = 1;
        miningStatement.setLong(paramIndex++, fromScn);
        miningStatement.setLong(paramIndex++, DmJdbcUtils.windowEndScn(window));
        for (DmTableMeta meta : split.getTableMetas()) {
            miningStatement.setString(paramIndex++, meta.qualifiedName());
        }
        miningResultSet = miningStatement.executeQuery();
        resultSetExhausted = false;
        currentWindow = window;
        windowFirstScn = window.get(0).firstChange;
        // the window end is the LARGEST next-change, not the last file's: with partial
        // overlaps inside the window the naive last-file value could stall the position
        windowLastNextScn = DmJdbcUtils.windowEndScn(window);
        log.info(
                "Mining {} archived log(s) [{} .. {}] from SCN {}.",
                window.size(),
                window.get(0).name,
                window.get(window.size() - 1).name,
                fromScn);
    }

    /** Ends the session and advances readScn to the end of the window. */
    private void finishWindow() throws SQLException, IOException {
        closeMiningQuery();
        endLogmnrSession();
        previousFile = currentWindow.get(currentWindow.size() - 1);
        currentWindow = null;
        long windowEnd = windowLastNextScn;
        windowFirstScn = -1L;
        windowLastNextScn = -1L;
        advanceWindowEnd(windowEnd);
    }

    private void closeMiningQuery() {
        try {
            if (miningResultSet != null) {
                miningResultSet.close();
            }
        } catch (SQLException ignore) {
        }
        try {
            if (miningStatement != null) {
                miningStatement.close();
            }
        } catch (SQLException ignore) {
        }
        miningResultSet = null;
        miningStatement = null;
    }

    private void endLogmnrSession() {
        if (logminerSessionActive) {
            try (CallableStatement end = connection.prepareCall("CALL DBMS_LOGMNR.END_LOGMNR()")) {
                end.execute();
            } catch (SQLException e) {
                log.warn(
                        "Failed to end LogMiner session, it will be reset by the next ADD_LOGFILE.",
                        e);
            }
            logminerSessionActive = false;
        }
    }

    private void waitForArchive() throws SQLException {
        if (config.isSwitchLogfile()) {
            try (Statement st = connection.createStatement()) {
                st.execute("ALTER SYSTEM SWITCH LOGFILE");
            } catch (SQLException e) {
                log.warn("Failed to force a redo log switch, waiting for the natural archive.", e);
            }
        }
        try {
            Thread.sleep(Math.max(1L, config.getPollIntervalMs()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Builds the mining query with per-table MINE_VALUE column blocks. */
    String buildMiningSql() {
        boolean direct =
                config.getTransactionMode() == DmCdcSourceConfig.TransactionMode.DIRECT;
        StringBuilder sql =
                new StringBuilder(
                        "SELECT SCN, OPERATION_CODE, OPERATION, SEG_OWNER, TABLE_NAME, XID");
        for (DmTableMeta meta : split.getTableMetas()) {
            TableBlock block = tableBlocks.get(meta.qualifiedName().toUpperCase());
            for (int i = 0; i < meta.columnCount(); i++) {
                String target = mineValueTarget(meta, meta.columnName(i)).replace("'", "''");
                sql.append(", DBMS_LOGMNR.MINE_VALUE(REDO_VALUE, '")
                        .append(target)
                        .append("') AS ")
                        .append(block.redoAlias(i));
                sql.append(", DBMS_LOGMNR.MINE_VALUE(UNDO_VALUE, '")
                        .append(target)
                        .append("') AS ")
                        .append(block.undoAlias(i));
            }
        }
        sql.append(", ROLL_BACK FROM V$LOGMNR_CONTENTS WHERE SCN >= ? AND SCN < ? ");
        if (direct) sql.append("AND OPERATION_CODE IN (1,2,3,4,5,255) ");
        sql.append("AND (");
        if (!direct) sql.append("OPERATION_CODE IN (7,36,38) OR ");
        sql.append("UPPER(SEG_OWNER || '.' || TABLE_NAME) IN (");
        for (int i = 0; i < split.getTableMetas().size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("UPPER(?)");
        }
        sql.append(")) ORDER BY SCN, RBASQN, RBABLK, RBABYTE");
        return sql.toString();
    }

    /** The column argument of MINE_VALUE, spelled according to logminer.mine-value-format. */
    private String mineValueTarget(DmTableMeta meta, String column) {
        switch (config.getMineValueFormat()) {
            case UPPER:
                return meta.getSchema().toUpperCase()
                        + "."
                        + meta.getTable().toUpperCase()
                        + "."
                        + column.toUpperCase();
            case QUOTED:
                return DmJdbcUtils.quote(meta.getSchema()) + "." + DmJdbcUtils.quote(meta.getTable())
                        + "." + DmJdbcUtils.quote(column);
            case ASIS:
            default:
                return meta.getSchema() + "." + meta.getTable() + "." + column;
        }
    }

    /** True when the reader currently buffers unfinished transactions. */
    boolean hasPendingTransactions() {
        return draining != null || !transactionBuffer.isEmpty();
    }

    public DmIncrementalSplit getSplit() {
        return split;
    }

    public void close() {
        closeMiningQuery();
        endLogmnrSessionQuietly();
        try {
            if (connection != null) {
                connection.close();
            }
        } catch (SQLException ignore) {
        }
        connection = null;
    }

    private void endLogmnrSessionQuietly() {
        if (connection == null) {
            return;
        }
        try (CallableStatement end = connection.prepareCall("CALL DBMS_LOGMNR.END_LOGMNR()")) {
            end.execute();
        } catch (SQLException ignore) {
        }
        logminerSessionActive = false;
    }

    // ------------------------------------------------------------------
    // Buffer structures
    // ------------------------------------------------------------------

    /** One buffered change row of a not-yet-committed transaction. */
    private static final class BufferedRow {
        final long scn;
        final String tableId;
        final RowKind rowKind;
        final Object[] fields;
        /** Estimated heap bytes of this row, for the byte budget. */
        final long estimatedBytes;

        BufferedRow(long scn, String tableId, RowKind rowKind, Object[] fields, long estimatedBytes) {
            this.scn = scn;
            this.tableId = tableId;
            this.rowKind = rowKind;
            this.fields = fields;
            this.estimatedBytes = estimatedBytes;
        }
    }

    /** A transaction whose rows are buffered until COMMIT/ROLLBACK. */
    private static final class PendingTransaction {
        final String xid;
        final List<BufferedRow> rows = new ArrayList<>();
        long firstScn = Long.MAX_VALUE;
        long lastScn = -1L;
        long bufferedBytes = 0L;

        PendingTransaction(String xid) {
            this.xid = xid;
        }
    }

    // ------------------------------------------------------------------
    // Per-table column block inside the mining ResultSet
    // ------------------------------------------------------------------

    /** Column block of one table inside the mining ResultSet. */
    class TableBlock {
        private final DmTableMeta meta;
        private final int blockStartIndex;
        private final String aliasPrefix;
        /** Column positions (0-based inside meta) of the primary key columns. */
        private final int[] primaryKeyIndexes;

        TableBlock(DmTableMeta meta, int tableIndex) {
            this.meta = meta;
            this.aliasPrefix = "T" + tableIndex;
            int start = 7; // 1-based: SCN, OPERATION_CODE, OPERATION, SEG_OWNER, TABLE_NAME, XID
            for (DmTableMeta m : split.getTableMetas()) {
                if (m == meta) {
                    break;
                }
                start += 2 * m.columnCount();
            }
            this.blockStartIndex = start;
            List<String> pks = meta.getPrimaryKeys();
            int[] indexes = new int[pks.size()];
            int filled = 0;
            for (int i = 0; i < meta.columnCount() && filled < pks.size(); i++) {
                if (pks.contains(meta.columnName(i))) {
                    indexes[filled++] = i;
                }
            }
            if (filled < indexes.length) {
                // a constraint column that is no longer part of the table: mark as absent (-1)
                java.util.Arrays.fill(indexes, filled, indexes.length, -1);
            }
            this.primaryKeyIndexes = indexes;
        }

        String redoAlias(int column) {
            return aliasPrefix + "_R" + column;
        }

        String undoAlias(int column) {
            return aliasPrefix + "_U" + column;
        }

        /**
         * Emits (or buffers) one row from the REDO (after-image) or UNDO (before-image) side.
         * Returns the number of rows emitted (1, or 0 in buffered mode — the row is buffered).
         */
        int emitRow(Collector<SeaTunnelRow> output, RowKind rowKind, ResultSet rs, boolean redoSide)
                throws SQLException, IOException {
            Object[] fields = readFields(rs, redoSide);
            String tableId = meta.qualifiedName();
            if (inBufferedMode()) {
                bufferRow(rs.getLong("SCN"), rs.getString("XID"), tableId, rowKind, fields);
                return 0;
            }
            collect(output, tableId, rowKind, fields);
            return 1;
        }

        /**
         * Handles UPDATE: compares the mined REDO vs UNDO values of the primary key. When the key
         * changed, a DELETE(old row) + INSERT(new row) pair is produced, otherwise a single
         * UPDATE_AFTER row carrying the new image.
         */
        int emitUpdate(Collector<SeaTunnelRow> output, long scn, String xid, ResultSet rs)
                throws SQLException, IOException {
            Object[] redoFields = readFields(rs, true);
            Object[] undoFields = readFields(rs, false);
            boolean pkChanged = false;
            for (int pkIndex : primaryKeyIndexes) {
                if (pkIndex < 0) {
                    continue;
                }
                String redo = rs.getString(blockStartIndex + 2 * pkIndex);
                String undo = rs.getString(blockStartIndex + 2 * pkIndex + 1);
                if (redo == null && undo == null) {
                    continue;
                }
                if (redo == null || undo == null || !redo.equals(undo)) {
                    pkChanged = true;
                    break;
                }
            }
            String tableId = meta.qualifiedName();
            if (inBufferedMode()) {
                if (pkChanged) {
                    // delete the old key first, then insert the new one; downstream sinks are
                    // expected to be idempotent (at-least-once)
                    bufferRow(scn, xid, tableId, RowKind.DELETE, undoFields);
                    bufferRow(scn, xid, tableId, RowKind.INSERT, redoFields);
                } else {
                    bufferRow(scn, xid, tableId, RowKind.UPDATE_AFTER, redoFields);
                }
                return 0;
            }
            if (pkChanged) {
                collect(output, tableId, RowKind.DELETE, undoFields);
                collect(output, tableId, RowKind.INSERT, redoFields);
                return 2;
            }
            collect(output, tableId, RowKind.UPDATE_AFTER, redoFields);
            return 1;
        }

        private boolean inBufferedMode() {
            return config.getTransactionMode()
                    == DmCdcSourceConfig.TransactionMode.BUFFERED;
        }

        private Object[] readFields(ResultSet rs, boolean redoSide) throws SQLException {
            Object[] fields = new Object[meta.columnCount()];
            for (int i = 0; i < fields.length; i++) {
                int columnIndex = blockStartIndex + 2 * i + (redoSide ? 0 : 1);
                String mined = rs.getString(columnIndex);
                try {
                    fields[i] = DmTypeMapping.fromMinedString(mined, meta.columnType(i));
                } catch (RuntimeException e) {
                    throw new SQLException("Invalid mined value for " + meta.qualifiedName()
                            + "." + meta.columnName(i) + " at SCN " + rs.getLong("SCN"), e);
                }
            }
            return fields;
        }

        private void collect(
                Collector<SeaTunnelRow> output, String tableId, RowKind rowKind, Object[] fields) {
            SeaTunnelRow row = new SeaTunnelRow(fields);
            row.setRowKind(rowKind);
            row.setTableId(tableId);
            output.collect(row);
        }
    }
}
