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

package org.apache.seatunnel.connectors.cdc.dm;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions;

import java.io.Serializable;

import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.CHUNK_COLUMN;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.CHUNK_SIZE;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.DDL_POLICY;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.DRIVER;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.FETCH_SIZE;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.LOGMINER_OPTIONS;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.MAX_BUFFERED_BYTES;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.MAX_BUFFERED_ROWS;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.MAX_LOADED_FILES;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.MINE_VALUE_FORMAT;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.PASSWORD;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.POLL_INTERVAL;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.SNAPSHOT_STRICT;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.INCLUSIVE_END;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.MAX_COLUMNS;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.SCAN_LIMIT;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.SNAPSHOT_LOOKBACK_FILES;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.STARTUP_MODE;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.STARTUP_SCN;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.STARTUP_TIMESTAMP;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.SWITCH_LOGFILE;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.TABLE_NAMES;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.TRANSACTION_MODE;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.URL;
import static org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions.USERNAME;

/** The SPI factory of the DM (Dameng) CDC source. */
public class DmCdcSourceFactory implements TableSourceFactory {

    @Override
    public String factoryIdentifier() {
        return DmCdcSourceOptions.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(URL, USERNAME, PASSWORD, TABLE_NAMES)
                .optional(
                        DRIVER,
                        CHUNK_SIZE,
                        CHUNK_COLUMN,
                        SNAPSHOT_STRICT,
                        INCLUSIVE_END,
                        MAX_COLUMNS,
                        SCAN_LIMIT,
                        SNAPSHOT_LOOKBACK_FILES,
                        STARTUP_MODE,
                        STARTUP_SCN,
                        STARTUP_TIMESTAMP,
                        POLL_INTERVAL,
                        SWITCH_LOGFILE,
                        LOGMINER_OPTIONS,
                        TRANSACTION_MODE,
                        MAX_LOADED_FILES,
                        MAX_BUFFERED_ROWS,
                        MAX_BUFFERED_BYTES,
                        FETCH_SIZE,
                        MINE_VALUE_FORMAT,
                        DDL_POLICY)
                .build();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        DmCdcSourceConfig config = DmCdcSourceConfig.from(context.getOptions());
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new DmCdcSource(config);
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return DmCdcSource.class;
    }
}
