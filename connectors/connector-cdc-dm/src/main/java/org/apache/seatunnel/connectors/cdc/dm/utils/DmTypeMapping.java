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

import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;

import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/** Type mapping and value conversion between DM JDBC and SeaTunnel types. */
@Slf4j
public class DmTypeMapping {

    private static final DateTimeFormatter TIME = new java.time.format.DateTimeFormatterBuilder()
            .appendPattern("HH:mm:ss")
            .appendFraction(java.time.temporal.ChronoField.NANO_OF_SECOND, 0, 9, true)
            .toFormatter(java.util.Locale.ROOT)
            .withResolverStyle(java.time.format.ResolverStyle.STRICT);
    private static final DateTimeFormatter TIMESTAMP = new java.time.format.DateTimeFormatterBuilder()
            .append(DateTimeFormatter.ISO_LOCAL_DATE).appendLiteral(' ').append(TIME)
            .toFormatter(java.util.Locale.ROOT)
            .withResolverStyle(java.time.format.ResolverStyle.STRICT);

    private DmTypeMapping() {}

    /** Maps a DM column type (from ALL_TAB_COLUMNS.DATA_TYPE) to a SeaTunnel type. */
    public static SeaTunnelDataType<?> toSeaTunnelType(
            String dmType, int precision, int scale) {
        String t = dmType == null ? "" : dmType.trim().toUpperCase();
        if (t.contains("TIME ZONE")) {
            throw new IllegalArgumentException("Time zone conversion requires an explicit policy: " + dmType);
        }
        // strip a possible "(...)" suffix, e.g. VARCHAR(10) / NUMBER(10, 2)
        int p = t.indexOf('(');
        if (p > 0) {
            t = t.substring(0, p).trim();
        }
        switch (t) {
            case "CHAR":
            case "CHARACTER":
            case "VARCHAR":
            case "VARCHAR2":
            case "TEXT":
            case "LONG":
            case "LONGVARCHAR":
            case "CLOB":
            case "NCLOB":
            case "JSON":
            case "XMLTYPE":
            case "BFILE":
                return BasicType.STRING_TYPE;
            case "NUMERIC":
            case "NUMBER":
            case "DEC":
            case "DECIMAL":
                int p2 = precision <= 0 ? 38 : precision;
                if (p2 > 38 || scale < 0 || scale > p2) {
                    throw new IllegalArgumentException("Unsupported DECIMAL(" + precision + "," + scale + ")");
                }
                return new DecimalType(p2, scale);
            case "TINYINT":
                return BasicType.BYTE_TYPE;
            case "SMALLINT":
            case "SHORT":
                return BasicType.SHORT_TYPE;
            case "INTEGER":
            case "INT":
            case "PLS_INTEGER":
                return BasicType.INT_TYPE;
            case "BIGINT":
            case "BIG":
            case "BIGSERIAL":
                return BasicType.LONG_TYPE;
            case "BIT":
            case "BOOL":
            case "BOOLEAN":
                return BasicType.BOOLEAN_TYPE;
            case "REAL":
            case "FLOAT":
            case "FLOAT4":
            case "FLOAT8":
            case "DOUBLE":
            case "DOUBLE PRECISION":
            case "BINARY_FLOAT":
            case "BINARY_DOUBLE":
                return BasicType.DOUBLE_TYPE;
            case "BINARY":
            case "VARBINARY":
            case "RAW":
            case "BLOB":
            case "IMAGE":
            case "LONGVARBINARY":
            case "LONG RAW":
                return PrimitiveByteArrayType.INSTANCE;
            case "DATE":
                return LocalTimeType.LOCAL_DATE_TYPE;
            case "TIME":

                return LocalTimeType.LOCAL_TIME_TYPE;
            case "TIMESTAMP":
            case "DATETIME":

                return LocalTimeType.LOCAL_DATE_TIME_TYPE;
            default:
                // Give the best-effort mapping so that the job is still runnable.
                log.warn(
                        "Unknown DM type [{}], fallback to STRING type. "
                                + "Customize the mapping if needed.",
                        dmType);
                return BasicType.STRING_TYPE;
        }
    }

    /** Converts a JDBC object read in the snapshot phase to the SeaTunnel representation. */
    public static Object fromJdbcObject(Object jdbcValue, SeaTunnelDataType<?> type) {
        if (jdbcValue == null) {
            return null;
        }
        if (jdbcValue instanceof java.sql.Blob || jdbcValue instanceof java.sql.Clob) {
            return readLob(jdbcValue);
        }
        switch (type.getSqlType()) {
            case STRING:
                return jdbcValue.toString();
            case BOOLEAN:
                if (jdbcValue instanceof Boolean) {
                    return jdbcValue;
                }
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).intValue() != 0;
                }
                return parseBoolean(jdbcValue.toString());
            case TINYINT:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).byteValue();
                }
                return Byte.parseByte(jdbcValue.toString().trim());
            case SMALLINT:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).shortValue();
                }
                return Short.parseShort(jdbcValue.toString());
            case INT:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).intValue();
                }
                return Integer.parseInt(jdbcValue.toString());
            case BIGINT:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).longValue();
                }
                return Long.parseLong(jdbcValue.toString());
            case FLOAT:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).floatValue();
                }
                return Float.parseFloat(jdbcValue.toString());
            case DOUBLE:
                if (jdbcValue instanceof Number) {
                    return ((Number) jdbcValue).doubleValue();
                }
                return Double.parseDouble(jdbcValue.toString());
            case DECIMAL:
                if (jdbcValue instanceof BigDecimal) {
                    return jdbcValue;
                }
                return new BigDecimal(jdbcValue.toString());
            case BYTES:
                if (jdbcValue instanceof byte[]) {
                    return jdbcValue;
                }
                throw new IllegalArgumentException("Expected byte[] or Blob, received " + jdbcValue.getClass());
            case DATE:
                if (jdbcValue instanceof LocalDate) {
                    return jdbcValue;
                }
                if (jdbcValue instanceof Date) {
                    return ((Date) jdbcValue).toLocalDate();
                }
                if (jdbcValue instanceof Timestamp) {
                    return ((Timestamp) jdbcValue).toLocalDateTime().toLocalDate();
                }
                return parseDate(jdbcValue.toString());
            case TIME:
                if (jdbcValue instanceof LocalTime) {
                    return jdbcValue;
                }
                if (jdbcValue instanceof Time) {
                    return ((Time) jdbcValue).toLocalTime();
                }
                if (jdbcValue instanceof Timestamp) {
                    return ((Timestamp) jdbcValue).toLocalDateTime().toLocalTime();
                }
                return parseTime(jdbcValue.toString());
            case TIMESTAMP:
                if (jdbcValue instanceof LocalDateTime) {
                    return jdbcValue;
                }
                if (jdbcValue instanceof Timestamp) {
                    return ((Timestamp) jdbcValue).toLocalDateTime();
                }
                return parseTimestamp(jdbcValue.toString());
            default:
                return jdbcValue;
        }
    }

    /** Converts the string value mined by DBMS_LOGMNR.MINE_VALUE to the SeaTunnel representation. */
    public static Object fromMinedString(String mined, SeaTunnelDataType<?> type) {
        if (mined == null) {
            // only a real SQL NULL maps to null: a literal string "NULL"/"null" read from the
            // mined view is real data and must be preserved as a string
            return null;
        }
        // DM digs the LOB placeholder "OUT_BLOB"/"OUT_CLOB" when LOGMNR_PARSE_LOB = 0
        switch (type.getSqlType()) {
            case BOOLEAN:
                return parseBoolean(mined);
            case TINYINT:
                return Byte.parseByte(mined.trim());
            case SMALLINT:
                return Short.parseShort(mined.trim());
            case INT:
                return Integer.parseInt(mined.trim());
            case BIGINT:
                return Long.parseLong(mined.trim());
            case FLOAT:
                return Float.parseFloat(mined.trim());
            case DOUBLE:
                return Double.parseDouble(mined.trim());
            case DECIMAL:
                return new BigDecimal(mined.trim());
            case DATE:
                return parseDate(mined.trim());
            case TIME:
                return parseTime(mined.trim());
            case TIMESTAMP:
                return parseTimestamp(mined.trim());
            case BYTES:
                // Only decode unambiguous hex literals. Never encode the textual representation.
                if (!mined.matches("(?i)0x(?:[0-9a-f]{2})*")) {
                    throw new IllegalArgumentException("Unrecognized DM binary value, expected 0x-prefixed hex");
                }
                byte[] bytes = new byte[(mined.length() - 2) / 2];
                for (int i = 0; i < bytes.length; i++) {
                    bytes[i] = (byte) Integer.parseInt(mined.substring(2 + 2 * i, 4 + 2 * i), 16);
                }
                return bytes;
            case STRING:
            default:
                // keep the original text
                return mined;
        }
    }

    private static boolean parseBoolean(String value) {
        String s = value.trim();
        if ("1".equals(s) || "true".equalsIgnoreCase(s)) return true;
        if ("0".equals(s) || "false".equalsIgnoreCase(s)) return false;
        throw new IllegalArgumentException("Invalid DM boolean");
    }

    private static LocalDate parseDate(String s) {
        return parseTimestamp(s).toLocalDate();
    }

    private static LocalTime parseTime(String s) {
        return s.contains(" ") ? parseTimestamp(s).toLocalTime() : LocalTime.parse(s, TIME);
    }

    private static LocalDateTime parseTimestamp(String s) {
        String normalized = s.trim().replace('/', '-').replace('T', ' ');
        return normalized.length() == 10
                ? LocalDate.parse(normalized).atStartOfDay()
                : LocalDateTime.parse(normalized, TIMESTAMP);
    }

    private static Object readLob(Object value) {
        final long maxUnits = 16L * 1024 * 1024;
        try {
            if (value instanceof java.sql.Blob) {
                java.sql.Blob blob = (java.sql.Blob) value;
                try {
                    long length = blob.length();
                    if (length > maxUnits) throw new IllegalArgumentException("BLOB exceeds 16 MiB");
                    return length == 0 ? new byte[0] : blob.getBytes(1, Math.toIntExact(length));
                } finally {
                    blob.free();
                }
            }
            java.sql.Clob clob = (java.sql.Clob) value;
            try {
                long length = clob.length();
                if (length > maxUnits) throw new IllegalArgumentException("CLOB exceeds 16M characters");
                return length == 0 ? "" : clob.getSubString(1, Math.toIntExact(length));
            } finally {
                clob.free();
            }
        } catch (java.sql.SQLException e) {
            throw new IllegalArgumentException("Cannot materialize DM LOB", e);
        }
    }
}
