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

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SupportColumnProjection;
import org.apache.seatunnel.api.source.SupportParallelism;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceOptions;
import org.apache.seatunnel.connectors.cdc.dm.source.enumerator.DmCdcEnumeratorState;
import org.apache.seatunnel.connectors.cdc.dm.source.enumerator.DmCdcSourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.dm.source.reader.DmCdcSourceReader;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmCdcSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.stream.Collectors;

/**
 * The DM (Dameng) CDC source. It snapshots the captured tables (parallel chunk reads) and then
 * streams changes mined from the archived redo logs with DBMS_LOGMNR, emitting {@link
 * SeaTunnelRow} records whose {@link org.apache.seatunnel.api.table.type.RowKind} carries the
 * change type (+I / +U / -D).
 */
@Slf4j
public class DmCdcSource
        implements SeaTunnelSource<SeaTunnelRow, DmCdcSplit, DmCdcEnumeratorState>,
                SupportParallelism,
                SupportColumnProjection {

    private static final long serialVersionUID = 1L;

    private final DmCdcSourceConfig config;

    /** Resolved on the first getProducedCatalogTables call; tables are stable afterwards. */
    private transient volatile List<DmTableMeta> tableMetas;

    public DmCdcSource(DmCdcSourceConfig config) {
        this.config = config;
    }

    @Override
    public String getPluginName() {
        return DmCdcSourceOptions.IDENTIFIER;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.UNBOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return resolveTableMetas().stream()
                .map(DmTableMeta::toCatalogTable)
                .collect(Collectors.toList());
    }

    @Override
    public SourceReader<SeaTunnelRow, DmCdcSplit> createReader(
            SourceReader.Context readerContext) {
        return new DmCdcSourceReader(config, readerContext);
    }

    @Override
    public SourceSplitEnumerator<DmCdcSplit, DmCdcEnumeratorState> createEnumerator(
            SourceSplitEnumerator.Context<DmCdcSplit> enumeratorContext) {
        return new DmCdcSourceSplitEnumerator(config, resolveTableMetas(), enumeratorContext);
    }

    @Override
    public SourceSplitEnumerator<DmCdcSplit, DmCdcEnumeratorState> restoreEnumerator(
            SourceSplitEnumerator.Context<DmCdcSplit> enumeratorContext,
            DmCdcEnumeratorState checkpointState) {
        return new DmCdcSourceSplitEnumerator(
                config, resolveTableMetas(), enumeratorContext, checkpointState);
    }

    private List<DmTableMeta> resolveTableMetas() {
        if (tableMetas == null) {
            synchronized (this) {
                if (tableMetas == null) {
                    try {
                        List<DmTableMeta> metas = DmJdbcUtils.discoverTables(config);
                        DmJdbcUtils.validateCaptureTables(metas, config.getMaxColumns());
                        log.info(
                                "Resolved {} captured tables: {}",
                                metas.size(),
                                metas.stream()
                                        .map(DmTableMeta::qualifiedName)
                                        .collect(Collectors.joining(", ")));
                        tableMetas = metas;
                    } catch (Exception e) {
                        throw new RuntimeException(
                                "Failed to resolve table metadata of the DM CDC source.", e);
                    }
                }
            }
        }
        return tableMetas;
    }
}
