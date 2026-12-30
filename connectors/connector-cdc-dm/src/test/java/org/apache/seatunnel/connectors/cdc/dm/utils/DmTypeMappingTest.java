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

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Tests of the DM -> SeaTunnel type mapping and of the mined value conversion. */
class DmTypeMappingTest {

    @Test
    void mapsCommonDmTypes() {
        assertEquals(
                BasicType.STRING_TYPE, DmTypeMapping.toSeaTunnelType("VARCHAR", 50, 0));
        assertEquals(
                BasicType.STRING_TYPE, DmTypeMapping.toSeaTunnelType("VARCHAR2(100)", 100, 0));
        assertEquals(BasicType.INT_TYPE, DmTypeMapping.toSeaTunnelType("INTEGER", 10, 0));
        assertEquals(BasicType.LONG_TYPE, DmTypeMapping.toSeaTunnelType("BIGINT", 19, 0));
        assertEquals(BasicType.DOUBLE_TYPE, DmTypeMapping.toSeaTunnelType("DOUBLE", 24, 0));
        assertEquals(BasicType.BOOLEAN_TYPE, DmTypeMapping.toSeaTunnelType("BIT", 1, 0));
        assertEquals(
                DecimalType.class,
                DmTypeMapping.toSeaTunnelType("NUMBER(10,2)", 10, 2).getClass());
        assertEquals(
                LocalTimeType.LOCAL_DATE_TYPE, DmTypeMapping.toSeaTunnelType("DATE", 0, 0));
        assertEquals(
                LocalTimeType.LOCAL_TIME_TYPE, DmTypeMapping.toSeaTunnelType("TIME", 0, 0));
        assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                DmTypeMapping.toSeaTunnelType("TIMESTAMP(6)", 6, 0));
        // unknown types never fail the job: they degrade to STRING
        assertEquals(
                BasicType.STRING_TYPE, DmTypeMapping.toSeaTunnelType("SOMETHING_NEW", 0, 0));
    }

    @Test
    void decimalPrecisionAndScale() {
        DecimalType decimalType =
                (DecimalType) DmTypeMapping.toSeaTunnelType("NUMBER(12,4)", 12, 4);
        assertEquals(12, decimalType.getPrecision());
        assertEquals(4, decimalType.getScale());
        assertThrows(IllegalArgumentException.class,
                () -> DmTypeMapping.toSeaTunnelType("NUMBER(60,2)", 60, 2));
    }

    @Test
    void minedNullMapsToNull() {
        assertNull(DmTypeMapping.fromMinedString(null, BasicType.INT_TYPE));
    }

    @Test
    void minedLiteralNullStringIsPreserved() {
        // regression: the literal business string "NULL"/"null" must NOT become a database null
        assertEquals("NULL", DmTypeMapping.fromMinedString("NULL", BasicType.STRING_TYPE));
        assertEquals("null", DmTypeMapping.fromMinedString("null", BasicType.STRING_TYPE));
    }

    @Test
    void minedNumbers() {
        assertEquals(42, DmTypeMapping.fromMinedString("42", BasicType.INT_TYPE));
        assertEquals(42L, DmTypeMapping.fromMinedString("42", BasicType.LONG_TYPE));
        assertEquals(
                new BigDecimal("3.14"),
                DmTypeMapping.fromMinedString("3.14", new DecimalType(10, 2)));
        assertEquals(0.5d, DmTypeMapping.fromMinedString("0.5", BasicType.DOUBLE_TYPE));
    }

    @Test
    void minedBooleans() {
        assertEquals(Boolean.TRUE, DmTypeMapping.fromMinedString("1", BasicType.BOOLEAN_TYPE));
        assertEquals(Boolean.FALSE, DmTypeMapping.fromMinedString("0", BasicType.BOOLEAN_TYPE));
        assertEquals(Boolean.TRUE, DmTypeMapping.fromMinedString("true", BasicType.BOOLEAN_TYPE));
    }

    @Test
    void minedDateAndTime() {
        assertEquals(
                LocalDate.of(2026, 12, 21),
                DmTypeMapping.fromMinedString("2026-12-21", LocalTimeType.LOCAL_DATE_TYPE));
        assertEquals(
                LocalDateTime.of(2026, 12, 21, 10, 30, 0),
                DmTypeMapping.fromMinedString(
                        "2026-12-21 10:30:00", LocalTimeType.LOCAL_DATE_TIME_TYPE));
        assertEquals(
                LocalTime.of(10, 30, 0),
                DmTypeMapping.fromMinedString("10:30:00", LocalTimeType.LOCAL_TIME_TYPE));
    }

    @Test
    void minedGarbageNumberFailsLoudly() {
        // wrong data must fail the job instead of writing silently-wrong values
        assertThrows(
                NumberFormatException.class,
                () -> DmTypeMapping.fromMinedString("abc", BasicType.INT_TYPE));
    }

    @Test
    void parseFractionalSecondsAndRejectInvalidDates() {
        assertEquals(LocalDateTime.of(2026, 12, 22, 10, 20, 30, 123456000),
                DmTypeMapping.fromMinedString("2026-12-22 10:20:30.123456", LocalTimeType.LOCAL_DATE_TIME_TYPE));
        assertEquals(LocalTime.of(10, 20, 30, 123456789),
                DmTypeMapping.fromMinedString("10:20:30.123456789", LocalTimeType.LOCAL_TIME_TYPE));
        assertThrows(java.time.DateTimeException.class, () ->
                DmTypeMapping.fromMinedString("2026-02-30", LocalTimeType.LOCAL_DATE_TYPE));
        assertThrows(java.time.DateTimeException.class, () ->
                DmTypeMapping.fromMinedString("bad", LocalTimeType.LOCAL_DATE_TIME_TYPE));
        assertThrows(IllegalArgumentException.class,
                () -> DmTypeMapping.toSeaTunnelType("TIMESTAMP(6) WITH TIME ZONE", 0, 0));
    }

    @Test
    void numericStringsAreValuesNotAscii() {
        assertEquals((byte) 1, DmTypeMapping.fromJdbcObject("1", BasicType.BYTE_TYPE));
        assertEquals(true, DmTypeMapping.fromJdbcObject("1", BasicType.BOOLEAN_TYPE));
        assertThrows(IllegalArgumentException.class,
                () -> DmTypeMapping.fromMinedString("?", BasicType.BOOLEAN_TYPE));
    }

    @Test
    void lobObjectsAndHex() throws Exception {
        byte[] data = {0, 15, -1};
        org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> binary =
                DmTypeMapping.toSeaTunnelType("BLOB", 0, 0);
        org.junit.jupiter.api.Assertions.assertArrayEquals(data, (byte[]) DmTypeMapping.fromJdbcObject(
                new javax.sql.rowset.serial.SerialBlob(data), binary));
        assertEquals("测试", DmTypeMapping.fromJdbcObject(
                new javax.sql.rowset.serial.SerialClob("测试".toCharArray()), BasicType.STRING_TYPE));
        org.junit.jupiter.api.Assertions.assertArrayEquals(data,
                (byte[]) DmTypeMapping.fromMinedString("0x000fff", binary));
        assertThrows(IllegalArgumentException.class, () -> DmTypeMapping.fromMinedString("OUT_BLOB", binary));
    }
}
