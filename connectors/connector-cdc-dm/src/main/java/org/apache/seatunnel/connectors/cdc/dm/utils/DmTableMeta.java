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

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** Lightweight, serializable metadata of one captured DM table. */
@Getter
@ToString
@EqualsAndHashCode
public class DmTableMeta implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String schema;
    private final String table;

    /** Ordered column names, in the table definition order. */
    private final List<ColumnMeta> columns;

    /** Ordered primary key column names, empty when the table has no primary key. */
    private final List<String> primaryKeys;

    public DmTableMeta(String schema, String table, List<ColumnMeta> columns, List<String> primaryKeys) {
        this.schema = schema;
        this.table = table;
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        this.primaryKeys = Collections.unmodifiableList(new ArrayList<>(primaryKeys));
    }

    public String qualifiedName() {
        return schema + "." + table;
    }

    public int columnCount() {
        return columns.size();
    }

    public String columnName(int index) {
        return columns.get(index).name;
    }

    public SeaTunnelDataType<?> columnType(int index) {
        return columns.get(index).seaTunnelType;
    }

    public SeaTunnelRowType toRowType() {
        String[] names = new String[columns.size()];
        SeaTunnelDataType<?>[] types = new SeaTunnelDataType<?>[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            names[i] = columns.get(i).name;
            types[i] = columns.get(i).seaTunnelType;
        }
        return new SeaTunnelRowType(names, types);
    }

    /** Builds a standard {@link CatalogTable} for this table (used by getProducedCatalogTables). */
    public CatalogTable toCatalogTable() {
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (ColumnMeta column : columns) {
            PhysicalColumn physical =
                    PhysicalColumn.of(
                            column.name,
                            column.seaTunnelType,
                            column.length,
                            column.nullable,
                            column.defaultValue,
                            column.comment);
            schemaBuilder.column(physical);
        }
        if (!primaryKeys.isEmpty()) {
            schemaBuilder.primaryKey(PrimaryKey.of(table, new ArrayList<>(primaryKeys)));
        }
        TablePath tablePath = TablePath.of(null, schema, table);
        return CatalogTable.of(
                TableIdentifier.of(DmJdbcUtils.CATALOG_NAME, tablePath),
                schemaBuilder.build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "DM CDC source table " + qualifiedName());
    }

    /** Single column metadata. */
    @Getter
    @ToString
    @EqualsAndHashCode
    public static class ColumnMeta implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String name;
        private final String dmType;
        private final int length;
        private final int precision;
        private final int scale;
        private final boolean nullable;
        private final String defaultValue;
        private final String comment;
        private final SeaTunnelDataType<?> seaTunnelType;

        public ColumnMeta(
                String name,
                String dmType,
                int length,
                int precision,
                int scale,
                boolean nullable,
                String defaultValue,
                String comment) {
            this.name = name;
            this.dmType = dmType;
            this.length = length;
            this.precision = precision;
            this.scale = scale;
            this.nullable = nullable;
            this.defaultValue = defaultValue;
            this.comment = comment;
            this.seaTunnelType = DmTypeMapping.toSeaTunnelType(dmType, precision, scale);
        }
    }

    public static List<String> lowerCase(List<String> values) {
        return values.stream().map(String::toLowerCase).collect(Collectors.toList());
    }
}
