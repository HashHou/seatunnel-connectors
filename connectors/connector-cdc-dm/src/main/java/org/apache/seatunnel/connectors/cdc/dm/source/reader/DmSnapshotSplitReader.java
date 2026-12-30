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
import org.apache.seatunnel.connectors.cdc.dm.source.enumerator.DmSnapshotSplitGenerator;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTypeMapping;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

/** Reads one snapshot chunk with a plain JDBC range query. */
@Slf4j
public class DmSnapshotSplitReader {

    private final DmCdcSourceConfig config;
    private final DmSnapshotSplit split;

    private Connection connection;
    private PreparedStatement statement;
    private ResultSet resultSet;

    public DmSnapshotSplitReader(DmCdcSourceConfig config, DmSnapshotSplit split) {
        this.config = config;
        this.split = split;
    }

    public void open() throws SQLException {
        connection = DmJdbcUtils.openConnection(config);
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < split.getTableMeta().columnCount(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append(DmJdbcUtils.quote(split.getTableMeta().columnName(i)));
        }
        sql.append(" FROM ").append(DmSnapshotSplitGenerator.qualifiedTable(split.getTableMeta()));
        String rangePredicate = buildChunkPredicate(split);
        if (rangePredicate != null) {
            sql.append(" WHERE ").append(rangePredicate);
        }
        statement = connection.prepareStatement(sql.toString());
        statement.setFetchSize(config.getFetchSize());
        if (split.getChunkColumn() != null) {
            // both chunk shapes bind (start, end) in this order
            statement.setBigDecimal(1, split.getChunkStart());
            statement.setBigDecimal(2, split.getChunkEnd());
        }
        resultSet = statement.executeQuery();
        log.info("Snapshot split {} opened: {}", split.splitId(), sql);
    }

    /**
     * Builds the range predicate of a chunk. Every chunk has a lower AND an upper bound (the last
     * chunk is the closed range [start, end]) so that no row is ever read twice. NULL values of
     * the chunk column never satisfy a range comparison, so they are appended to the last chunk.
     *
     * <p>Package-private for unit testing.
     */
    static String buildChunkPredicate(DmSnapshotSplit split) {
        if (split.getChunkColumn() == null) {
            // single chunk covering the whole table, no range predicate
            return null;
        }
        String column = DmJdbcUtils.quote(split.getChunkColumn());
        if (split.isLastChunk()) {
            return "(" + column + " >= ? AND " + column + " <= ? OR " + column + " IS NULL)";
        }
        return column + " >= ? AND " + column + " < ?";
    }

    /**
     * Reads at most {@code maxRows} rows of the chunk.
     *
     * @return true when the chunk still has more rows after this call, false when it is exhausted
     */
    public boolean pollBatch(Collector<SeaTunnelRow> output, int maxRows) throws SQLException {
        int emitted = 0;
        int columnCount = split.getTableMeta().columnCount();
        while (emitted < maxRows && resultSet.next()) {
            // a fresh array per row: SeaTunnelRow keeps the array reference and downstream
            // stages may buffer rows asynchronously
            Object[] fields = new Object[columnCount];
            for (int i = 0; i < columnCount; i++) {
                Object jdbcValue = resultSet.getObject(i + 1);
                fields[i] =
                        DmTypeMapping.fromJdbcObject(jdbcValue, split.getTableMeta().columnType(i));
            }
            SeaTunnelRow row = new SeaTunnelRow(fields);
            row.setRowKind(RowKind.INSERT);
            row.setTableId(split.getTableMeta().qualifiedName());
            output.collect(row);
            emitted++;
        }
        return emitted == maxRows;
    }

    public DmSnapshotSplit getSplit() {
        return split;
    }

    public void close() {
        try {
            if (resultSet != null) {
                resultSet.close();
            }
        } catch (SQLException ignore) {
        }
        try {
            if (statement != null) {
                statement.close();
            }
        } catch (SQLException ignore) {
        }
        try {
            if (connection != null) {
                connection.close();
            }
        } catch (SQLException ignore) {
        }
        resultSet = null;
        statement = null;
        connection = null;
    }
}
