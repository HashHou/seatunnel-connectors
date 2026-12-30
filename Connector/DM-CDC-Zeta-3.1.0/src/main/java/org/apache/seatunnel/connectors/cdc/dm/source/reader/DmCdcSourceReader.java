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
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.event.SnapshotSplitFinishedEvent;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmCdcSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;

/**
 * The DM CDC source reader. It routes snapshot splits to {@link DmSnapshotSplitReader} and the
 * single incremental split to {@link DmLogMinerSplitReader}, and reports finished snapshot splits
 * to the enumerator so the snapshot phase can end.
 */
@Slf4j
public class DmCdcSourceReader implements SourceReader<SeaTunnelRow, DmCdcSplit> {

    /** Snapshot rows emitted per pollNext call. */
    private static final int SNAPSHOT_ROWS_PER_POLL = 4096;

    /** Idle sleep when there is no work to do (waiting for split assignment). */
    private static final long IDLE_SLEEP_MS = 50L;

    /** Rate limit of idle-time split requests (they are only a safety net). */
    private static final long SPLIT_REQUEST_INTERVAL_MS = 2000L;

    private volatile boolean noMoreSplits;
    private long lastSplitRequestMs = 0L;

    private final DmCdcSourceConfig config;
    private final SourceReader.Context context;

    private final Queue<DmSnapshotSplit> snapshotQueue = new LinkedList<>();

    private DmSnapshotSplitReader currentSnapshotReader;
    private DmLogMinerSplitReader incrementalReader;

    public DmCdcSourceReader(DmCdcSourceConfig config, SourceReader.Context context) {
        this.config = config;
        this.context = context;
    }

    @Override
    public void open() {
        // connections are opened lazily per split
    }

    @Override
    public void addSplits(List<DmCdcSplit> splits) {
        for (DmCdcSplit split : splits) {
            if (split.getKind() == DmCdcSplit.SplitKind.SNAPSHOT) {
                snapshotQueue.add((DmSnapshotSplit) split);
            } else {
                DmIncrementalSplit incrementalSplit = (DmIncrementalSplit) split;
                if (incrementalReader != null
                        && incrementalSplit.getCurrentScn()
                                <= incrementalReader.getSplit().getCurrentScn()) {
                    // keep the newer SCN (e.g. the restored checkpoint rejected a stale
                    // fallback split): mining from an older SCN would replay old data
                    log.warn(
                            "Ignoring incremental split from SCN {} because the running reader is "
                                    + "already at SCN {}.",
                            incrementalSplit.getCurrentScn(),
                            incrementalReader.getSplit().getCurrentScn());
                    continue;
                }
                if (incrementalReader != null) {
                    incrementalReader.close();
                }
                incrementalReader = new DmLogMinerSplitReader(config, incrementalSplit);
                try {
                    incrementalReader.open();
                } catch (Exception e) {
                    incrementalReader.close();
                    incrementalReader = null;
                    throw new RuntimeException("Failed to open LogMiner reader.", e);
                }
            }
        }
    }

    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (incrementalReader != null) {
            incrementalReader.poll(output);
            return;
        }
        if (currentSnapshotReader == null && !snapshotQueue.isEmpty()) {
            DmSnapshotSplit next = snapshotQueue.poll();
            currentSnapshotReader = new DmSnapshotSplitReader(config, next);
            currentSnapshotReader.open();
        }
        if (currentSnapshotReader != null) {
            boolean hasMore = currentSnapshotReader.pollBatch(output, SNAPSHOT_ROWS_PER_POLL);
            if (!hasMore) {
                String deliveryId = currentSnapshotReader.getSplit().deliveryId();
                String finishedId = currentSnapshotReader.getSplit().splitId();
                currentSnapshotReader.close();
                currentSnapshotReader = null;
                // report immediately: a lost event (crash before delivery) is healed by
                // re-assigning the split from the enumerator's "assigned" checkpoint set
                context.sendSourceEventToEnumerator(
                        new SnapshotSplitFinishedEvent(
                                java.util.Collections.singletonList(finishedId), deliveryId));
                log.info("Snapshot split {} finished.", finishedId);
            }
            return;
        }
        // no split at hand: periodically ASK the enumerator for splits (defense against a
        // lost assignment/registration handshake that would otherwise idle both sides
        // forever), then idle briefly
        long now = System.currentTimeMillis();
        if (!noMoreSplits && now - lastSplitRequestMs >= SPLIT_REQUEST_INTERVAL_MS) {
            lastSplitRequestMs = now;
            context.sendSplitRequest();
        }
        Thread.sleep(IDLE_SLEEP_MS);
    }

    @Override
    public List<DmCdcSplit> snapshotState(long checkpointId) {
        List<DmCdcSplit> state = new ArrayList<>();
        if (currentSnapshotReader != null) {
            state.add(currentSnapshotReader.getSplit());
        }
        state.addAll(snapshotQueue);
        if (incrementalReader != null) {
            state.add(incrementalReader.getSplit().asState());
        }
        return state;
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
        log.debug("No more splits will be assigned to this subtask.");
    }

    @Override
    public void handleSourceEvent(SourceEvent sourceEvent) {
        // no event from the enumerator is needed by the reader
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // nothing to do
    }

    @Override
    public void cancel() {
        closeQuietly();
    }

    @Override
    public void close() throws IOException {
        closeQuietly();
    }

    private void closeQuietly() {
        if (currentSnapshotReader != null) {
            currentSnapshotReader.close();
            currentSnapshotReader = null;
        }
        if (incrementalReader != null) {
            incrementalReader.close();
            incrementalReader = null;
        }
        snapshotQueue.clear();
    }
}
