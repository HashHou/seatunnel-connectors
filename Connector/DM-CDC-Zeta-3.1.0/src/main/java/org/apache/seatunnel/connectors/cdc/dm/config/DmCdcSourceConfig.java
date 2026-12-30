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

package org.apache.seatunnel.connectors.cdc.dm.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;
import java.util.List;

/** Immutable configuration of the DM CDC source. It is safe to serialize. */
@Getter
@ToString
public class DmCdcSourceConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    @ToString.Exclude
    private final String url;
    private final String driver;
    private final String username;

    /** Never included in toString()/logs. */
    @ToString.Exclude
    private final String password;

    private final List<String> tableNames;
    private final int chunkSize;
    private final String chunkColumn;

    private final StartupMode startupMode;
    private final Long startupScn;
    private final Long startupTimestamp;

    private final long pollIntervalMs;
    private final boolean switchLogfile;
    private final int logminerOptions;
    private final TransactionMode transactionMode;
    private final int maxLoadedFiles;
    private final long maxBufferedRows;
    private final long maxBufferedBytes;
    private final int snapshotLookbackFiles;
    private final boolean snapshotStrict;
    private final boolean inclusiveEnd;
    private final int maxColumns;
    private final int scanLimit;
    private final int fetchSize;
    private final DdlPolicy ddlPolicy;
    private final MineValueFormat mineValueFormat;

    /** committed_data_only(2) + dict_from_online_catalog(16) + no_sql_delimiter(64) + no_rowid_in_stmt(2048). */
    private static final int OPTIONS_DIRECT_DEFAULT = 2130;

    /** dict_from_online_catalog(16) + no_sql_delimiter(64) + no_rowid_in_stmt(2048). */
    private static final int OPTIONS_BUFFERED_DEFAULT = 2128;

    private DmCdcSourceConfig(ReadonlyConfig readonlyConfig) {
        this.url = readonlyConfig.get(DmCdcSourceOptions.URL);
        this.driver = readonlyConfig.get(DmCdcSourceOptions.DRIVER);
        this.username = readonlyConfig.get(DmCdcSourceOptions.USERNAME);
        this.password = readonlyConfig.get(DmCdcSourceOptions.PASSWORD);
        this.tableNames = readonlyConfig.get(DmCdcSourceOptions.TABLE_NAMES);
        this.chunkSize = readonlyConfig.get(DmCdcSourceOptions.CHUNK_SIZE);
        this.chunkColumn = readonlyConfig.get(DmCdcSourceOptions.CHUNK_COLUMN);
        this.startupMode = readonlyConfig.get(DmCdcSourceOptions.STARTUP_MODE);
        this.startupScn = readonlyConfig.get(DmCdcSourceOptions.STARTUP_SCN);
        this.startupTimestamp = readonlyConfig.get(DmCdcSourceOptions.STARTUP_TIMESTAMP);
        this.pollIntervalMs = readonlyConfig.get(DmCdcSourceOptions.POLL_INTERVAL);
        this.switchLogfile = readonlyConfig.get(DmCdcSourceOptions.SWITCH_LOGFILE);
        this.transactionMode = readonlyConfig.get(DmCdcSourceOptions.TRANSACTION_MODE);
        this.maxLoadedFiles = readonlyConfig.get(DmCdcSourceOptions.MAX_LOADED_FILES);
        this.maxBufferedRows = readonlyConfig.get(DmCdcSourceOptions.MAX_BUFFERED_ROWS);
        this.maxBufferedBytes = readonlyConfig.get(DmCdcSourceOptions.MAX_BUFFERED_BYTES);
        this.snapshotLookbackFiles = readonlyConfig.get(DmCdcSourceOptions.SNAPSHOT_LOOKBACK_FILES);
        this.fetchSize = readonlyConfig.get(DmCdcSourceOptions.FETCH_SIZE);
        this.ddlPolicy = readonlyConfig.get(DmCdcSourceOptions.DDL_POLICY);
        this.mineValueFormat = readonlyConfig.get(DmCdcSourceOptions.MINE_VALUE_FORMAT);
        this.logminerOptions =
                readonlyConfig
                        .getOptional(DmCdcSourceOptions.LOGMINER_OPTIONS)
                        .orElse(
                                transactionMode == TransactionMode.BUFFERED
                                        ? OPTIONS_BUFFERED_DEFAULT
                                        : OPTIONS_DIRECT_DEFAULT);
        snapshotStrict = readonlyConfig.get(DmCdcSourceOptions.SNAPSHOT_STRICT);
        inclusiveEnd = readonlyConfig.get(DmCdcSourceOptions.INCLUSIVE_END);
        maxColumns = readonlyConfig.get(DmCdcSourceOptions.MAX_COLUMNS);
        scanLimit = readonlyConfig.get(DmCdcSourceOptions.SCAN_LIMIT);
        if (tableNames.isEmpty() || chunkSize <= 0 || fetchSize <= 0 || pollIntervalMs <= 0
                || maxLoadedFiles <= 0 || maxLoadedFiles > Integer.MAX_VALUE - 16
                || snapshotLookbackFiles < 0 || snapshotLookbackFiles == Integer.MAX_VALUE
                || maxBufferedRows <= 0 || maxBufferedBytes <= 0 || scanLimit <= 0 || maxColumns < 9
                || (startupMode == StartupMode.SCN && (startupScn == null || startupScn <= 0))) {
            throw new IllegalArgumentException("Invalid DM CDC table list, SCN or reader limits");
        }
        verifyOptionsMatchTransactionMode();
    }

    private void verifyOptionsMatchTransactionMode() {
        // COMMITTED_DATA_ONLY = option bit 2 (per the DM DBMS_LOGMNR manual)
        boolean committedDataOnly = (logminerOptions & 2) != 0;
        if (transactionMode == TransactionMode.DIRECT && !committedDataOnly) {
            throw new IllegalArgumentException(
                    "logminer.options must include COMMITTED_DATA_ONLY (bit 2) when "
                            + "logminer.transaction-mode = DIRECT: DIRECT does not buffer "
                            + "transactions itself, so without it uncommitted rows would be "
                            + "emitted and rolled-back rows written to the sink.");
        }
        if (transactionMode == TransactionMode.BUFFERED && committedDataOnly) {
            throw new IllegalArgumentException(
                    "logminer.options must NOT include COMMITTED_DATA_ONLY (bit 2) when "
                            + "logminer.transaction-mode = BUFFERED: the buffered mode groups "
                            + "rows by XID itself and must see the raw COMMIT/ROLLBACK records "
                            + "which COMMITTED_DATA_ONLY would filter/delay.");
        }
    }

    public static DmCdcSourceConfig from(ReadonlyConfig readonlyConfig) {
        return new DmCdcSourceConfig(readonlyConfig);
    }

    /** Startup semantics of the source. */
    public enum StartupMode {
        /** Snapshot all captured tables, then stream changes from the beginning of streaming. */
        INITIAL,
        /** Skip snapshot, only stream changes generated after the job starts. */
        LATEST,
        /** Skip snapshot, stream from the given SCN (see {@code startup.scn}). */
        SCN,
        /** Skip snapshot, stream from the archived log that covers the given time. */
        TIMESTAMP
    }

    /** Policy on DDL records of captured tables found in the redo log. */
    public enum DdlPolicy {
        /** Log and drop DDL records. */
        IGNORE,
        /** Stop the job with an exception when a captured table receives DDL. */
        FAIL
    }

    /**
     * Spelling of the column argument of DBMS_LOGMNR.MINE_VALUE. The DM manual does not define
     * how case-sensitive identifiers are matched, so the format is switchable at job level.
     */
    public enum MineValueFormat {
        /** The real stored identifier, e.g. eco_ods.t_order.id. */
        ASIS,
        /** All parts upper-cased, e.g. ECO_ODS.T_ORDER.ID. */
        UPPER,
        /** Each part wrapped in double quotes, e.g. "eco_ods"."t_order"."id". */
        QUOTED
    }

    /** How the incremental phase groups records into transactions. */
    public enum TransactionMode {
        /**
         * Mine several archived logs per session; buffer rows by XID and emit only at COMMIT.
         * The resume SCN never advances past an unfinished transaction. Default.
         */
        BUFFERED,
        /**
         * Legacy single-file session with COMMITTED_DATA_ONLY: no memory buffering, but a
         * transaction whose records span two archived logs may be lost.
         */
        DIRECT
    }
}
