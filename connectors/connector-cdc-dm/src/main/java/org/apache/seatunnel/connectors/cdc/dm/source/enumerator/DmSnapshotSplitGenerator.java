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

import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Generates snapshot splits of every captured table.
 *
 * <ul>
 *   <li>Tables with a numeric chunk column (chunk.column override, or a single numeric primary key)
 *       are split into {@code ceil(count / chunk.size)} range chunks by evenly dividing [min, max].
 *   <li>All other tables (composite/string primary key, no primary key) fall back to a single
 *       chunk that covers the whole table.
 * </ul>
 */
@Slf4j
public class DmSnapshotSplitGenerator {

    private final DmCdcSourceConfig config;
    private final List<DmTableMeta> tableMetas;

    public DmSnapshotSplitGenerator(DmCdcSourceConfig config, List<DmTableMeta> tableMetas) {
        this.config = config;
        this.tableMetas = tableMetas;
    }

    public List<DmSnapshotSplit> generate() throws SQLException {
        List<DmSnapshotSplit> splits = new ArrayList<>();
        try (Connection connection = DmJdbcUtils.openConnection(config)) {
            for (DmTableMeta tableMeta : tableMetas) {
                splits.addAll(splitTable(connection, tableMeta));
            }
        }
        log.info("Generated {} snapshot splits for {} tables.", splits.size(), tableMetas.size());
        return splits;
    }

    private List<DmSnapshotSplit> splitTable(Connection connection, DmTableMeta tableMeta)
            throws SQLException {
        String chunkColumn = resolveChunkColumn(tableMeta);
        if (chunkColumn == null) {
            log.warn(
                    "Table {} has no numeric single-column primary key (and no chunk.column "
                            + "override), falls back to a single snapshot chunk. Snapshot of this "
                            + "table cannot run in parallel.",
                    tableMeta.qualifiedName());
            return singleChunk(tableMeta, 0);
        }

        String sql =
                "SELECT MIN("
                        + DmJdbcUtils.quote(chunkColumn)
                        + "), MAX("
                        + DmJdbcUtils.quote(chunkColumn)
                        + "), COUNT(*) FROM "
                        + qualifiedTable(tableMeta);
        BigDecimal min;
        BigDecimal max;
        long count;
        try (PreparedStatement ps = connection.prepareStatement(sql);
                ResultSet rs = ps.executeQuery()) {
            rs.next();
            min = rs.getBigDecimal(1);
            max = rs.getBigDecimal(2);
            count = rs.getLong(3);
        }
        if (min == null || max == null || count == 0) {
            log.info("Table {} is empty, still emit an empty chunk to keep the protocol.", tableMeta.qualifiedName());
            return singleChunk(tableMeta, 0);
        }

        int chunkSize = Math.max(1, config.getChunkSize());
        long chunkCount = (count + chunkSize - 1) / chunkSize;
        if (chunkCount <= 1) {
            return singleChunk(tableMeta, 0);
        }
        // evenly divide [min, max] into chunkCount ranges: step = ceil((max - min) / chunkCount)
        BigDecimal step =
                max.subtract(min)
                        .divide(
                                BigDecimal.valueOf(chunkCount),
                                18,
                                java.math.RoundingMode.CEILING);
        List<DmSnapshotSplit> chunks = new ArrayList<>();
        BigDecimal start = min;
        for (int i = 0; i < chunkCount; i++) {
            BigDecimal end;
            if (i == chunkCount - 1) {
                end = max;
            } else {
                end = min.add(step.multiply(BigDecimal.valueOf(i + 1L)));
                if (end.compareTo(start) <= 0) {
                    end = start.add(BigDecimal.ONE);
                }
            }
            chunks.add(new DmSnapshotSplit(tableMeta, i, chunkColumn, start, end, i == chunkCount - 1));
            start = end;
        }
        log.info(
                "Table {} split into {} chunks on column {} by ranges [{}, {}].",
                tableMeta.qualifiedName(),
                chunks.size(),
                chunkColumn,
                min,
                max);
        return chunks;
    }

    /** chunk.column override > single numeric primary key, otherwise null. */
    private String resolveChunkColumn(DmTableMeta tableMeta) {
        String override = config.getChunkColumn();
        if (override != null && !override.trim().isEmpty()) {
            // case-insensitive match, but return the column's real stored name so that the
            // snapshot range predicate quotes the exact identifier of the dictionary
            for (DmTableMeta.ColumnMeta column : tableMeta.getColumns()) {
                if (column.getName().equalsIgnoreCase(override.trim())) {
                    if (!isNumeric(column.getSeaTunnelType())) {
                        throw new IllegalArgumentException("chunk.column must be numeric: "
                                + tableMeta.qualifiedName() + "." + column.getName());
                    }
                    return column.getName();
                }
            }
            throw new IllegalArgumentException(
                    "Configured chunk.column ["
                            + override
                            + "] does not exist in table "
                            + tableMeta.qualifiedName());
        }
        if (tableMeta.getPrimaryKeys().size() == 1) {
            String pk = tableMeta.getPrimaryKeys().get(0);
            for (DmTableMeta.ColumnMeta column : tableMeta.getColumns()) {
                if (column.getName().equals(pk) && isNumeric(column.getSeaTunnelType())) {
                    return pk;
                }
            }
        }
        return null;
    }

    private static boolean isNumeric(org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> type) {
        switch (type.getSqlType()) {
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case DECIMAL:
            case FLOAT:
            case DOUBLE:
                return true;
            default:
                return false;
        }
    }

    private static List<DmSnapshotSplit> singleChunk(DmTableMeta tableMeta, int index) {
        List<DmSnapshotSplit> chunks = new ArrayList<>();
        chunks.add(new DmSnapshotSplit(tableMeta, index, null, null, null, true));
        return chunks;
    }

    public static String qualifiedTable(DmTableMeta tableMeta) {
        return DmJdbcUtils.quote(tableMeta.getSchema()) + "." + DmJdbcUtils.quote(tableMeta.getTable());
    }
}
