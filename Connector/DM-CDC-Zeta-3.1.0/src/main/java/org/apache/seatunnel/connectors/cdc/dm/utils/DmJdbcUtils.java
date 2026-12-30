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

import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/** JDBC helpers against the DM system dictionary (Oracle-compatible views). */
@Slf4j
public class DmJdbcUtils {

    public static final String CATALOG_NAME = "DM";

    /** Info of one archived log file that covers a given SCN range. */
    public static class ArchivedLog {
        public final String name;
        public final long firstChange;
        public final long sequence;

        /** Normalize database metadata to [firstChange, nextChange) once at the JDBC boundary. */
        public static ArchivedLog fromDatabase(String name, long first, long last,
                long sequence, boolean inclusive) throws IOException {
            if (name == null || name.trim().isEmpty() || first < 0 || last < first
                    || (inclusive && last == Long.MAX_VALUE) || (!inclusive && first == last)) {
                throw new IOException("Invalid DM archive metadata for " + name + " [" + first + "," + last + "]");
            }
            return new ArchivedLog(name, first, inclusive ? last + 1 : last, sequence);
        }
        public final long nextChange;

        public ArchivedLog(String name, long firstChange, long nextChange) {
            this(name, firstChange, nextChange, -1L);
        }

        private ArchivedLog(String name, long firstChange, long nextChange, long sequence) {
            this.sequence = sequence;
            this.name = name;
            this.firstChange = firstChange;
            this.nextChange = nextChange;
        }
    }

    private DmJdbcUtils() {}

    public static Connection openConnection(DmCdcSourceConfig config) throws SQLException {
        try {
            Class.forName(config.getDriver());
        } catch (ClassNotFoundException e) {
            throw new SQLException(
                    "DM JDBC driver class not found: "
                            + config.getDriver()
                            + ". Please put DmJdbcDriver18.jar into $SEATUNNEL_HOME/lib.",
                    e);
        }
        Connection connection = DriverManager.getConnection(config.getUrl(), config.getUsername(), config.getPassword());
        return connection;
    }

    /**
     * Normalizes a user-given identifier for pattern splitting. Matching itself is
     * case-insensitive, so the case here only affects internal placeholder handling.
     */
    public static String normalizeIdentifier(String identifier) {
        return identifier == null ? null : identifier.trim().toUpperCase();
    }

    /**
     * Expands "SCHEMA.TABLE" patterns ('%' wildcard, case-insensitive) against ALL_TABLES and loads
     * the metadata of every matched table. Every table is loaded exactly once, even when several
     * patterns match it; case-only-different tables are rejected (they would collide inside the
     * mining table map).
     */
    public static List<DmTableMeta> discoverTables(DmCdcSourceConfig config) throws SQLException {
        try (Connection connection = openConnection(config)) {
            List<String[]> allMatched = new ArrayList<>();
            for (String pattern : config.getTableNames()) {
                String normalized = normalizeIdentifier(pattern);
                String schemaPart;
                String tablePart;
                int dot = normalized.indexOf('.');
                if (dot <= 0 || dot == normalized.length() - 1) {
                    throw new IllegalArgumentException(
                            "Invalid table name pattern ["
                                    + pattern
                                    + "], expected \"SCHEMA.TABLE\" where '%' is the wildcard.");
                }
                schemaPart = normalized.substring(0, dot);
                tablePart = normalized.substring(dot + 1);
                allMatched.addAll(queryTableNames(connection, schemaPart, tablePart));
            }
            List<String[]> unique = dedupeMatchedTables(allMatched);
            if (unique.isEmpty()) {
                throw new IllegalArgumentException(
                        "No table matched the configured table-names: " + config.getTableNames());
            }
            List<DmTableMeta> tables = new ArrayList<>();
            for (String[] schemaAndTable : unique) {
                tables.add(loadTableMeta(connection, schemaAndTable[0], schemaAndTable[1]));
            }
            return tables;
        }
    }

    /**
     * Deduplicates the (OWNER, TABLE) pairs matched by the patterns, keeping a stable order, and
     * rejects case-only-different pairs: "T_USER" and "t_user" are two distinct tables in a
     * CASE_SENSITIVE = Y instance but share one mining-table key, which would silently route both
     * tables' rows through one column mapping.
     *
     * <p>Package-private pure function for unit testing.
     */
    public static List<String[]> dedupeMatchedTables(List<String[]> matched) {
        List<String[]> unique = new ArrayList<>();
        java.util.Map<String, String> keyToRealName = new java.util.LinkedHashMap<>();
        for (String[] pair : matched) {
            String realName = pair[0] + "." + pair[1];
            String key = realName.toUpperCase();
            String existing = keyToRealName.get(key);
            if (existing == null) {
                keyToRealName.put(key, realName);
                unique.add(pair);
            } else if (!existing.equals(realName)) {
                throw new IllegalArgumentException(
                        "Ambiguous captured tables ["
                                + existing
                                + "] and ["
                                + realName
                                + "] differ only by letter case. The mining table map is "
                                + "case-insensitive, so both tables cannot be captured by the same "
                                + "job. Narrow the table-names patterns (use quoted exact names) or "
                                + "split them into separate jobs.");
            }
            // same real name matched twice: silently dropped
        }
        return unique;
    }

    private static List<String[]> queryTableNames(
            Connection connection, String schemaPattern, String tablePattern) throws SQLException {
        // Match case-insensitively on both sides: a DM instance created with
        // CASE_SENSITIVE = N stores unquoted identifiers in LOWER case, while the default
        // CASE_SENSITIVE = Y stores them in UPPER case. UPPER() on the dictionary side plus an
        // upper-cased LIKE pattern makes the discovery work on both kinds of instances,
        // whatever case the user writes in table-names.
        String sql =
                "SELECT OWNER, TABLE_NAME FROM ALL_TABLES "
                        + "WHERE UPPER(OWNER) LIKE ? ESCAPE '/' AND UPPER(TABLE_NAME) LIKE ? ESCAPE '/'";
        List<String[]> result = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, toLikePattern(schemaPattern).toUpperCase());
            ps.setString(2, toLikePattern(tablePattern).toUpperCase());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String owner = rs.getString(1);
                    String table = rs.getString(2);
                    if (matches(schemaPattern, owner) && matches(tablePattern, table)) {
                        result.add(new String[] {owner, table});
                    }
                }
            }
        }
        return result;
    }

    /** Escapes a user pattern into a LIKE pattern, keeping '%' as the wildcard. */
    static String toLikePattern(String pattern) {
        StringBuilder sb = new StringBuilder();
        for (char c : pattern.toCharArray()) {
            if (c == '%') {
                sb.append('%');
            } else if (c == '/' || c == '_') {
                sb.append('/').append(c);
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    /** Full wildcard match ('%') of a user pattern against a value, ignoring case. */
    static boolean matches(String pattern, String value) {
        String regex =
                Pattern.quote(pattern)
                        .replace("%", "\\E.*\\Q");
        // Pattern.quote produces \Q...\Q pairs, the replace above turns '%' into regex ".*"
        return Pattern.compile(regex, Pattern.CASE_INSENSITIVE).matcher(value).matches();
    }

    /** Loads columns and primary key of one table from the dictionary. */
    public static DmTableMeta loadTableMeta(Connection connection, String schema, String table)
            throws SQLException {
        List<DmTableMeta.ColumnMeta> columns = new ArrayList<>();
        // Column comments live in ALL_COL_COMMENTS, join there for the comment field.
        String columnSql =
                "SELECT C.COLUMN_NAME, C.DATA_TYPE, C.DATA_LENGTH, C.DATA_PRECISION, C.DATA_SCALE, "
                        + "C.NULLABLE, C.DATA_DEFAULT, M.COMMENTS "
                        + "FROM ALL_TAB_COLUMNS C "
                        + "LEFT JOIN ALL_COL_COMMENTS M "
                        + "  ON C.OWNER = M.OWNER AND C.TABLE_NAME = M.TABLE_NAME "
                        + " AND C.COLUMN_NAME = M.COLUMN_NAME "
                        + "WHERE C.OWNER = ? AND C.TABLE_NAME = ? "
                        + "ORDER BY C.COLUMN_ID";
        try (PreparedStatement ps = connection.prepareStatement(columnSql)) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    columns.add(
                            new DmTableMeta.ColumnMeta(
                                    rs.getString(1),
                                    rs.getString(2),
                                    rs.getInt(3),
                                    rs.getInt(4),
                                    rs.getInt(5),
                                    "Y".equalsIgnoreCase(rs.getString(6)),
                                    rs.getString(7),
                                    rs.getString(8)));
                }
            }
        }
        if (columns.isEmpty()) {
            throw new SQLException("Table " + schema + "." + table + " not found or has no column.");
        }
        List<String> primaryKeys = new ArrayList<>();
        String pkSql =
                "SELECT CC.COLUMN_NAME "
                        + "FROM ALL_CONSTRAINTS C "
                        + "JOIN ALL_CONS_COLUMNS CC "
                        + "  ON C.OWNER = CC.OWNER AND C.CONSTRAINT_NAME = CC.CONSTRAINT_NAME "
                        + "WHERE C.OWNER = ? AND C.TABLE_NAME = ? AND C.CONSTRAINT_TYPE = 'P' "
                        + "ORDER BY CC.POSITION";
        try (PreparedStatement ps = connection.prepareStatement(pkSql)) {
            ps.setString(1, schema);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    primaryKeys.add(rs.getString(1));
                }
            }
        }
        return new DmTableMeta(schema, table, columns, primaryKeys);
    }

    /** Raw high watermark. Replaying its boundary is intentional for INITIAL. */
    public static long getCurrentArchivedScn(Connection connection) throws SQLException {
        try (PreparedStatement ps =
                connection.prepareStatement(
                        "SELECT IFNULL(MAX(NEXT_CHANGE#), 0) FROM V$ARCHIVED_LOG");
                ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }


    /**
     * The SCN to start streaming from for startup.mode = timestamp.
     *
     * <p>It must be the FIRST_CHANGE# of the newest archived log that <b>started before</b> the
     * given time, i.e. {@code MAX(FIRST_CHANGE#) WHERE FIRST_TIME <= userTime}. Mining from there
     * replays all changes committed around the given time; changes committed slightly before the
     * timestamp are delivered twice and absorbed by the (required) idempotent sink. Starting any
     * later would silently skip the tail of the log file that covers the requested time.
     *
     * <p>When the given time predates every archived log, mining starts from the oldest available
     * archived log.
     */
    public static long findScnByTimestamp(Connection connection, long epochMillis)
            throws SQLException {
        long target = -1L;
        String coveringSql =
                "SELECT MAX(FIRST_CHANGE#) FROM V$ARCHIVED_LOG WHERE FIRST_TIME <= ?";
        try (PreparedStatement ps = connection.prepareStatement(coveringSql)) {
            ps.setTimestamp(1, new java.sql.Timestamp(epochMillis));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                target = rs.getLong(1);
            }
        }
        if (target > 0) {
            return target;
        }
        // user time predates every archived log (or no log at all): take the oldest log start
        String oldestSql =
                "SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG WHERE FIRST_CHANGE# > 0";
        try (PreparedStatement ps = connection.prepareStatement(oldestSql)) {
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                long oldest = rs.getLong(1);
                if (oldest <= 0) {
                    throw new SQLException(
                            "No archived log exists at all, cannot start from timestamp "
                                    + epochMillis
                                    + ". Enable ARCH_INI first.");
                }
                return oldest;
            }
        }
    }

    /**
     * The current write LSN of the database (V$RLOG.CUR_LSN). Used by startup.mode = latest so
     * that streaming only delivers changes committed after the job starts, instead of replaying
     * history that is already archived. Falls back to the highest archived SCN when V$RLOG is not
     * readable (older/limited DM builds), which replays a bounded amount of history instead.
     */
    public static long getCurrentScn(Connection connection) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT CUR_LSN FROM V$RLOG");
                ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                long curLsn = rs.getLong(1);
                if (curLsn > 0) {
                    return curLsn;
                }
            }
        } catch (SQLException e) {
            log.warn(
                    "Failed to read V$RLOG.CUR_LSN, falling back to the highest archived SCN: {}",
                    e.getMessage());
        }
        return getCurrentArchivedScn(connection);
    }

    /** Quotes a DM identifier to be safely embedded into SQL. */
    public static String quote(String identifier) {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    public static void checkSequence(ArchivedLog previous, ArchivedLog current) throws IOException {
        if (previous != null && previous.sequence >= 0 && current.sequence >= 0
                && current.sequence != previous.sequence + 1
                && !(current.sequence == previous.sequence && current.name.equals(previous.name))) {
            throw new IOException("Non-contiguous DM archive sequence: "
                    + previous.sequence + " -> " + current.sequence);
        }
    }

    /**
     * Verifies that the archived logs of a mining window are contiguous: every file must start
     * exactly where the previous one ended. An internal hole would silently skip a log range,
     * so it fails the job instead; an overlap only warns (the rows would be mined twice and the
     * buffered mode absorbs the duplicate commit).
     *
     * <p>The exact FIRST_CHANGE#/NEXT_CHANGE# adjacency semantics can vary slightly between DM
     * builds; if a healthy archive reports a gap on the target version, this is the first place
     * to check during bring-up.
     */
    public static void checkWindowContiguity(List<ArchivedLog> window) throws IOException {
        for (int i = 1; i < window.size(); i++) {
            ArchivedLog previous = window.get(i - 1);
            ArchivedLog current = window.get(i);
            checkSequence(previous, current);
            if (current.firstChange > previous.nextChange) {
                throw new IOException(
                        String.format(
                                "Archived log gap inside the mining window: %s ends at SCN %d but "
                                        + "%s starts at SCN %d. A log file in between was removed "
                                        + "(check ARCH_SPACE_LIMIT / archive retention). Increase "
                                        + "the retention policy and restart the job.",
                                previous.name,
                                previous.nextChange,
                                current.name,
                                current.firstChange));
            }
            if (current.firstChange < previous.nextChange) {
                log.warn(
                        "Archived logs {} and {} overlap (SCN {} < {}); rows may be mined twice, "
                                + "absorbed by the idempotent sink.",
                        previous.name,
                        current.name,
                        current.firstChange,
                        previous.nextChange);
            }
        }
    }

    /**
     * Checks the dm.ini parameters this connector depends on. Any returned message is a hard
     * error that must stop the job: silent wrong data is worse than a stopped job.
     *
     * <ul>
     *   <li>ARCH_INI = 1: LogMiner can only mine archived logs.
     *   <li>RLOG_APPEND_LOGIC = 2: full-row logical logging; "= 1" would emit partial rows on
     *       UPDATE/DELETE and "= 0" no logical log at all.
     *   <li>RLOG_LLOG_COMPRESS = 0: compressed INSERT logical logs cannot be mined by MINE_VALUE.
     *       The parameter does not exist on older DM builds; a missing row is treated as 0.
     * </ul>
     */
    public static List<String> checkDmParameters(Connection connection) throws SQLException {
        List<String> problems = new ArrayList<>();
        String sql =
                "SELECT PARA_NAME, PARA_VALUE FROM V$DM_INI WHERE PARA_NAME IN "
                        + "('ARCH_INI', 'RLOG_APPEND_LOGIC', 'RLOG_LLOG_COMPRESS')";
        java.util.Map<String, String> values = new java.util.HashMap<>();
        try (PreparedStatement ps = connection.prepareStatement(sql);
                ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                values.put(rs.getString(1), rs.getString(2));
            }
        }
        String archIni = values.get("ARCH_INI");
        if (archIni == null || !"1".equals(archIni.trim())) {
            problems.add(
                    "dm.ini ARCH_INI = "
                            + archIni
                            + " (must be 1: archived logging is required for LogMiner)");
        }
        String appendLogic = values.get("RLOG_APPEND_LOGIC");
        if (appendLogic == null || !"2".equals(appendLogic.trim())) {
            problems.add(
                    "dm.ini RLOG_APPEND_LOGIC = "
                            + appendLogic
                            + " (must be 2: full-row logical logging; 1 emits partial rows, 0 none)");
        }
        String llogCompress = values.get("RLOG_LLOG_COMPRESS");
        if (llogCompress != null && !"0".equals(llogCompress.trim())) {
            problems.add(
                    "dm.ini RLOG_LLOG_COMPRESS = "
                            + llogCompress
                            + " (must be 0: compressed INSERT logical logs cannot be mined by MINE_VALUE)");
        }
        return problems;
    }

    /** Throws a SQLException listing every dm.ini parameter problem found by {@link
     * #checkDmParameters(Connection)}.
     */
    public static void verifyDmParameters(Connection connection) throws SQLException {
        List<String> problems = checkDmParameters(connection);
        if (!problems.isEmpty()) {
            throw new SQLException(
                    "The DM instance is not configured for CDC harvesting, fix these dm.ini "
                            + "parameters and restart the instance: "
                            + String.join("; ", problems));
        }
    }

    // ------------------------------------------------------------------
    // Snapshot-start safety: cover transactions that started before the job
    // ------------------------------------------------------------------

    /** Positive LSN, zero for no active writer, -1 if the probe is unavailable. */
    public static long getOldestActiveTransactionScn(Connection connection) {
        String[] candidates = {
            "SELECT MIN(START_LSN) FROM V$TRX WHERE START_LSN > 0",
            "SELECT MIN(START_SCN) FROM V$TRX WHERE START_SCN > 0"
        };
        for (String sql : candidates) {
            try (PreparedStatement ps = connection.prepareStatement(sql);
                    ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    long value = rs.getLong(1);
                    if (value > 0) {
                        return value;
                    }
                    // zero rows / all null: no active transaction, also a valid answer
                    return 0L;
                }
            } catch (SQLException e) {
                log.debug("Active-transaction probe [{}] unavailable: {}", sql, e.getMessage());
            }
        }
        return -1L;
    }

    /**
     * Steps back {@code files} archived log files from the one covering {@code scn} and returns
     * that file's FIRST_CHANGE#: starting incremental mining there replays a bounded history so
     * that transactions which started before the job launch are still complete when they commit.
     * Returns {@code scn} itself when files is 0 or when the archive chain is shorter.
     */
    public static long lookbackArchivedScn(Connection connection, long scn, int files)
            throws SQLException {
        if (files <= 0) {
            return scn;
        }
        String sql =
                "SELECT DISTINCT FIRST_CHANGE# FROM V$ARCHIVED_LOG WHERE FIRST_CHANGE# <= ? "
                        + "ORDER BY FIRST_CHANGE# DESC LIMIT ?";
        List<Long> starts = new ArrayList<>();
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, scn);
            ps.setInt(2, files + 1);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    starts.add(rs.getLong(1));
                }
            }
        }
        if (starts.isEmpty()) {
            return scn;
        }
        // starts[0] is the newest one covering/below scn; the desired start is starts[last]
        return starts.get(starts.size() - 1);
    }

    /** The FIRST_CHANGE# of the oldest existing archived log, -1 when none exists. */
    public static long getEarliestArchivedScn(Connection connection) throws SQLException {
        String sql = "SELECT MIN(FIRST_CHANGE#) FROM V$ARCHIVED_LOG WHERE FIRST_CHANGE# > 0";
        try (PreparedStatement ps = connection.prepareStatement(sql);
                ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    // ------------------------------------------------------------------
    // Mining window building (pure functions, unit tested)
    // ------------------------------------------------------------------

    /**
     * Builds the mining window from the archived logs whose NEXT_CHANGE# is after {@code fromScn}
     * (sorted ascending by FIRST_CHANGE#):
     *
     * <ol>
     *   <li>exact duplicates are dropped (multi-destination archiving lists the same segment
     *       once per destination);
     *   <li>files fully contained in a previous file's range are dropped (a re-archived subset);
     *   <li>the window starts at the file covering {@code fromScn} and takes up to {@code
     *       maxFiles} following files;
     *   <li>an internal gap fails the job.
     * </ol>
     *
     * <p>Returns an empty list when {@code fromScn} lies ahead of every archived log (waiting for
     * the next archive).
     *
     * <p>Package-private pure function for unit testing.
     */
    public static List<ArchivedLog> buildWindow(List<ArchivedLog> sortedCandidates, long fromScn, int maxFiles)
            throws IOException {
        if (sortedCandidates == null || sortedCandidates.isEmpty()) {
            return new ArrayList<>();
        }
        // 1) drop exact duplicates (same range from another archive destination)
        List<ArchivedLog> distinct = new ArrayList<>();
        java.util.Set<String> seenRanges = new java.util.HashSet<>();
        java.util.Set<String> seenNames = new java.util.HashSet<>();
        for (ArchivedLog logFile : sortedCandidates) {
            String rangeKey = logFile.firstChange + ":" + logFile.nextChange;
            if (!seenRanges.add(rangeKey) || !seenNames.add(logFile.name)) {
                log.warn(
                        "Dropping duplicated archived log {} (range {}..{}), already loaded from "
                                + "another destination.",
                        logFile.name,
                        logFile.firstChange,
                        logFile.nextChange);
                continue;
            }
            distinct.add(logFile);
        }
        // 2) drop files fully contained in the range of an earlier file
        List<ArchivedLog> reduced = new ArrayList<>();
        long maxNext = -1L;
        for (ArchivedLog logFile : distinct) {
            if (!reduced.isEmpty() && logFile.nextChange <= maxNext) {
                log.warn(
                        "Dropping archived log {} (range {}..{}) fully contained in an earlier "
                                + "loaded file; avoiding double mining of the same records.",
                        logFile.name,
                        logFile.firstChange,
                        logFile.nextChange);
                continue;
            }
            reduced.add(logFile);
            maxNext = Math.max(maxNext, logFile.nextChange);
        }
        if (reduced.isEmpty()) {
            return new ArrayList<>();
        }
        // 3) the covering file:
        //    - fromScn before every file: mine from the oldest available (nothing earlier
        //      exists on the instance)
        //    - otherwise: the last file starting at or before fromScn; when that file already
        //      ENDED at or before fromScn, fromScn lies past every candidate and there is
        //      nothing to mine yet (the caller waits for the next archive)
        int coveringIndex;
        if (fromScn < reduced.get(0).firstChange) {
            coveringIndex = 0;
        } else {
            coveringIndex = -1;
            for (int i = 0; i < reduced.size(); i++) {
                if (reduced.get(i).firstChange <= fromScn) {
                    coveringIndex = i;
                } else {
                    break;
                }
            }
            if (coveringIndex < 0) {
                coveringIndex = 0;
            }
            if (reduced.get(coveringIndex).nextChange <= fromScn) {
                return new ArrayList<>();
            }
        }
        // 4) slice the window: covering file + up to maxFiles-1 followers
        int endExclusive = Math.min(reduced.size(), coveringIndex + Math.max(1, maxFiles));
        List<ArchivedLog> window = new ArrayList<>(reduced.subList(coveringIndex, endExclusive));
        // 5) internal gap = hard error
        checkWindowContiguity(window);
        return window;
    }

    /**
     * The end position of a mining window: the LARGEST NEXT_CHANGE# of its files. With partial
     * overlaps inside the window the last file's end is not necessarily the maximum — using the
     * max prevents the read position from stalling.
     */
    public static long windowEndScn(List<ArchivedLog> window) {
        if (window == null || window.isEmpty()) {
            return -1L;
        }
        long max = -1L;
        for (ArchivedLog logFile : window) {
            max = Math.max(max, logFile.nextChange);
        }
        return max;
    }

    /** Fail before emitting snapshots when the incremental schema cannot be represented. */
    public static void validateCaptureTables(List<DmTableMeta> tables, int maxColumns) {
        long projection = 7;
        for (DmTableMeta table : tables) {
            projection += 2L * table.columnCount();
            for (DmTableMeta.ColumnMeta column : table.getColumns()) {
                String type = column.getDmType().trim().toUpperCase(java.util.Locale.ROOT);
                if (type.matches("(BLOB|CLOB|NCLOB|IMAGE|BFILE|TEXT)([(].*)?")) {
                    throw new IllegalArgumentException("LogMiner cannot guarantee a full LOB image for "
                            + table.qualifiedName() + "." + column.getName() + ". Exclude this table.");
                }
            }
        }
        if (projection > maxColumns) {
            throw new IllegalArgumentException("LogMiner query needs " + projection
                    + " columns. Split table-names across jobs or adjust logminer.max-columns-per-query.");
        }
    }
}
