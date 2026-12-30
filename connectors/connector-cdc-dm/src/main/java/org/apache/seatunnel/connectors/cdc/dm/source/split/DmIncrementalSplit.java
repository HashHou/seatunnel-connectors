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
import java.util.ArrayList;
import java.util.List;

/**
 * The single LogMiner streaming split of the incremental phase. It carries the current consumed SCN
 * which advances while mining; the checkpoint snapshots the whole split so streaming resumes from
 * {@code currentScn} after a restore.
 */
@ToString
public class DmIncrementalSplit implements DmCdcSplit, Serializable {

    private static final long serialVersionUID = 1L;

    private static final String SPLIT_ID = "dm-logminer-incremental";

    private final List<DmTableMeta> tableMetas;
    private final long startScn;

    /** The next SCN to mine. Mutable, advances after each archived file is fully consumed. */
    private long currentScn;

    public DmIncrementalSplit(List<DmTableMeta> tableMetas, long startScn) {
        this.tableMetas = new ArrayList<>(tableMetas);
        this.startScn = startScn;
        this.currentScn = startScn;
    }

    @Override
    public SplitKind getKind() {
        return SplitKind.INCREMENTAL;
    }

    @Override
    public String splitId() {
        return SPLIT_ID;
    }

    public List<DmTableMeta> getTableMetas() {
        return tableMetas;
    }

    public long getStartScn() {
        return startScn;
    }

    public long getCurrentScn() {
        return currentScn;
    }

    public void advanceTo(long scn) {
        this.currentScn = Math.max(this.currentScn, scn);
    }

    /** Returns a copy carrying the current SCN, used as the reader checkpoint state. */
    public DmIncrementalSplit asState() {
        return new DmIncrementalSplit(tableMetas, currentScn);
    }
}
