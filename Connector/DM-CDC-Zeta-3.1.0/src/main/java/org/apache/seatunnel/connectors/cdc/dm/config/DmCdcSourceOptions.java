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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;

import java.util.List;

/** Options for the DM (Dameng) CDC source connector. */
public class DmCdcSourceOptions {

    public static final String IDENTIFIER = "DM-CDC";

    // ------------------------------------------------------------------
    // Connection
    // ------------------------------------------------------------------

    public static final Option<String> URL =
            Options.key("url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "The JDBC url of the DM server, e.g. jdbc:dm://dm-host:5236?schema=SYSDBA");

    public static final Option<String> DRIVER =
            Options.key("driver")
                    .stringType()
                    .defaultValue("dm.jdbc.driver.DmDriver")
                    .withDescription("The JDBC driver class name of DM.");

    public static final Option<String> USERNAME =
            Options.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The user name used to access DM.");

    public static final Option<String> PASSWORD =
            Options.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The password used to access DM.");

    // ------------------------------------------------------------------
    // Captured tables
    // ------------------------------------------------------------------

    public static final Option<List<String>> TABLE_NAMES =
            Options.key("table-names")
                    .type(new TypeReference<List<String>>() {})
                    .noDefaultValue()
                    .withDescription(
                            "Tables to be captured, in the form \"SCHEMA.TABLE\" or \"SCHEMA_%.TABLE_%\" "
                                    + "('%' is the wildcard). DM stores unquoted identifiers in upper case, "
                                    + "so patterns are matched case-insensitively.");

    public static final Option<Integer> CHUNK_SIZE =
            Options.key("chunk.size")
                    .intType()
                    .defaultValue(8096)
                    .withDescription(
                            "The target row count of one snapshot chunk split. Only numeric single-column "
                                    + "primary keys (or the column given by 'chunk.column') are split into "
                                    + "range chunks; other tables fall back to a single chunk.");

    public static final Option<String> CHUNK_COLUMN =
            Options.key("chunk.column")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional. The numeric column used to split the snapshot into range chunks. "
                                    + "It overrides the primary key. Applies to all captured tables.");

    public static final Option<Integer> SNAPSHOT_LOOKBACK_FILES =
            Options.key("snapshot.logminer.lookback-files")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "startup.mode=INITIAL only: how many archived log files to step the "
                                    + "incremental start position back, so that DML records of transactions "
                                    + "that started (uncommitted) BEFORE the job launched are still mined "
                                    + "when they commit later. Best effort: when the oldest active transaction's "
                                    + "start position is readable from V$TRX the exact value is used; the lookback "
                                    + "is the fallback for DM builds where that query is unavailable. "
                                    + "Re-mined rows overlap the snapshot and are absorbed by the idempotent "
                                    + "sink. 0 disables the fallback.");
    public static final Option<Boolean> SNAPSHOT_STRICT =
            Options.key("snapshot.consistency.strict")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Require an active transaction probe and retained snapshot start.");

    public static final Option<Boolean> INCLUSIVE_END =
            Options.key("logminer.inclusive-end")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Treat NEXT_CHANGE# as the maximum included LSN. Disable only for exclusive boundaries.");

    public static final Option<Integer> MAX_COLUMNS =
            Options.key("logminer.max-columns-per-query")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Maximum number of projected mining columns.");

    public static final Option<Integer> SCAN_LIMIT =
            Options.key("poll.max-scanned-rows")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Upper bound on log records examined per poll.");


    // ------------------------------------------------------------------
    // Startup / offset
    // ------------------------------------------------------------------

    public static final Option<DmCdcSourceConfig.StartupMode> STARTUP_MODE =
            Options.key("startup.mode")
                    .enumType(DmCdcSourceConfig.StartupMode.class)
                    .defaultValue(DmCdcSourceConfig.StartupMode.INITIAL)
                    .withDescription(
                            "initial: snapshot all captured tables first, then continue with LogMiner "
                                    + "streaming; latest: skip snapshot and stream changes generated after "
                                    + "the job starts; scn: stream from the given SCN; timestamp: stream "
                                    + "from the SCN nearest to the given epoch milliseconds.");

    public static final Option<Long> STARTUP_SCN =
            Options.key("startup.scn")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Required when startup.mode = scn. The DM LSN/SCN to start streaming from.");

    public static final Option<Long> STARTUP_TIMESTAMP =
            Options.key("startup.timestamp")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Required when startup.mode = timestamp. Epoch milliseconds; the job starts "
                                    + "from the archived log that covers this time.");

    // ------------------------------------------------------------------
    // LogMiner / incremental phase
    // ------------------------------------------------------------------

    public static final Option<Long> POLL_INTERVAL =
            Options.key("poll.interval")
                    .longType()
                    .defaultValue(3000L)
                    .withDescription(
                            "Interval (ms) between two LogMiner polling rounds when no new archived log "
                                    + "is available.");

    public static final Option<Boolean> SWITCH_LOGFILE =
            Options.key("logminer.switch-logfile")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Whether to force a redo log switch (ALTER SYSTEM SWITCH LOGFILE) when the "
                                    + "online redo log has not been archived yet. It reduces latency on "
                                    + "low-write databases, at the cost of more small archive files. "
                                    + "Requires additional privilege.");

    public static final Option<Integer> LOGMINER_OPTIONS =
            Options.key("logminer.options")
                    .intType()
                    .noDefaultValue()
                    .withDescription(
                            "The OPTIONS value passed to DBMS_LOGMNR.START_LOGMNR. Default in "
                                    + "transaction-mode=buffered: 2128 = DICT_FROM_ONLINE_CATALOG(16) "
                                    + "+ NO_SQL_DELIMITER(64) + NO_ROWID_IN_STMT(2048); default in "
                                    + "transaction-mode=direct: 2130 = the same + COMMITTED_DATA_ONLY(2).");

    public static final Option<DmCdcSourceConfig.TransactionMode> TRANSACTION_MODE =
            Options.key("logminer.transaction-mode")
                    .enumType(DmCdcSourceConfig.TransactionMode.class)
                    .defaultValue(DmCdcSourceConfig.TransactionMode.BUFFERED)
                    .withDescription(
                            "buffered (default): multiple archived logs are mined in one session, "
                                    + "transactions are buffered and only emitted at COMMIT (by XID), so "
                                    + "cross-archive transactions are not lost and the resume SCN only advances "
                                    + "past fully finished transactions. direct: legacy behaviour, one archive "
                                    + "per session with COMMITTED_DATA_ONLY -- smaller memory footprint but "
                                    + "cross-archive transactions may be lost.");

    public static final Option<Integer> MAX_LOADED_FILES =
            Options.key("logminer.max-loaded-files")
                    .intType()
                    .defaultValue(20)
                    .withDescription(
                            "In transaction-mode=buffered: how many archived log files are added to "
                                    + "one LogMiner session. When more files exist, only the oldest N are loaded "
                                    + "and the rest are handled by the next rounds. Larger windows cover longer "
                                    + "cross-archive transactions at the cost of slower mining rounds.");

    public static final Option<Long> MAX_BUFFERED_ROWS =
            Options.key("logminer.max-buffered-rows")
                    .longType()
                    .defaultValue(1_000_000L)
                    .withDescription(
                            "In transaction-mode=buffered: maximum number of not-yet-committed rows "
                                    + "kept in memory across all transactions. The job fails when exceeded, which "
                                    + "protects against runaway long transactions on the source database.");

    public static final Option<Long> MAX_BUFFERED_BYTES =
            Options.key("logminer.max-buffered-bytes")
                    .longType()
                    .defaultValue(512L * 1024 * 1024)
                    .withDescription(
                            "In transaction-mode=buffered: estimated in-memory byte budget of not-yet-"
                                    + "committed rows (wide tables can exceed the row-count budget long before "
                                    + "it trips). The job fails when exceeded.");

    public static final Option<Integer> FETCH_SIZE =
            Options.key("fetch.size")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("The JDBC fetch size used by snapshot reads and LogMiner queries.");

    public static final Option<DmCdcSourceConfig.MineValueFormat> MINE_VALUE_FORMAT =
            Options.key("logminer.mine-value-format")
                    .enumType(DmCdcSourceConfig.MineValueFormat.class)
                    .defaultValue(DmCdcSourceConfig.MineValueFormat.ASIS)
                    .withDescription(
                            "How the column argument of DBMS_LOGMNR.MINE_VALUE is spelled. "
                                    + "asis: the real stored identifier (default, fits tables created with quoted "
                                    + "lower-case names); upper: force upper case (fits CASE_SENSITIVE=Y instances "
                                    + "with unquoted identifiers); quoted: wrap each identifier part in double "
                                    + "quotes. If incremental rows come out with NULL columns, switch this option.");

    public static final Option<DmCdcSourceConfig.DdlPolicy> DDL_POLICY =
            Options.key("ddl.policy")
                    .enumType(DmCdcSourceConfig.DdlPolicy.class)
                    .defaultValue(DmCdcSourceConfig.DdlPolicy.FAIL)
                    .withDescription(
                            "What to do when a captured table receives DDL in the redo log: "
                                    + "ignore (log only, default) or fail (stop the job).");

    private DmCdcSourceOptions() {}
}
