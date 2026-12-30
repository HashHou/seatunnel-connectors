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

package org.apache.seatunnel.connectors.cdc.dm.source.split;

import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import lombok.ToString;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * A range chunk of one captured table in the snapshot phase.
 *
 * <p>The range is [chunkStart, chunkEnd) on the chunk column, except the last chunk of the table
 * whose range is closed at chunkEnd. When {@code chunkColumn == null} the split covers the whole
 * table (single chunk, no range predicate).
 */
@ToString
public class DmSnapshotSplit implements DmCdcSplit, Serializable {

    private static final long serialVersionUID = 1L;

    // A new token for every delivery, including recovery and failed-reader retries.
    private final String deliveryId = java.util.UUID.randomUUID().toString();

    public String deliveryId() {
        return deliveryId;
    }

    public DmSnapshotSplit nextDelivery() {
        return new DmSnapshotSplit(this);
    }

    private DmSnapshotSplit(DmSnapshotSplit source) {
        splitId = source.splitId;
        tableMeta = source.tableMeta;
        chunkColumn = source.chunkColumn;
        chunkStart = source.chunkStart;
        chunkEnd = source.chunkEnd;
        lastChunk = source.lastChunk;
    }

    private final String splitId;
    private final DmTableMeta tableMeta;
    private final String chunkColumn;
    private final BigDecimal chunkStart;
    private final BigDecimal chunkEnd;
    private final boolean lastChunk;

    public DmSnapshotSplit(
            DmTableMeta tableMeta,
            int chunkIndex,
            String chunkColumn,
            BigDecimal chunkStart,
            BigDecimal chunkEnd,
            boolean lastChunk) {
        this.tableMeta = tableMeta;
        this.chunkColumn = chunkColumn;
        this.chunkStart = chunkStart;
        this.chunkEnd = chunkEnd;
        this.lastChunk = lastChunk;
        this.splitId = tableMeta.getSchema() + "." + tableMeta.getTable() + ":" + chunkIndex;
    }

    @Override
    public SplitKind getKind() {
        return SplitKind.SNAPSHOT;
    }

    @Override
    public String splitId() {
        return splitId;
    }

    public DmTableMeta getTableMeta() {
        return tableMeta;
    }

    public String getChunkColumn() {
        return chunkColumn;
    }

    public BigDecimal getChunkStart() {
        return chunkStart;
    }

    public BigDecimal getChunkEnd() {
        return chunkEnd;
    }

    public boolean isLastChunk() {
        return lastChunk;
    }
}
