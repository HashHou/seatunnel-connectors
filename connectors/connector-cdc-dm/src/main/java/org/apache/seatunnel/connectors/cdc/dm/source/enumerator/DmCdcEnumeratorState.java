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

import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;

import lombok.ToString;

import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Checkpoint state of {@link DmCdcSourceSplitEnumerator}. It captures the full split lifecycle:
 * not-yet-assigned splits, assigned-but-unfinished splits and finished split ids, together with
 * the incremental phase markers, so that a restore never replays already-consumed ranges.
 */
@ToString
public class DmCdcEnumeratorState implements Serializable {

    private static final long serialVersionUID = 2L;

    /** Snapshot splits not assigned to any reader at checkpoint time. */
    private final List<DmSnapshotSplit> pendingSnapshotSplits;

    /** Snapshot splits assigned to a reader and not confirmed finished at checkpoint time. */
    private final List<DmSnapshotSplit> assignedSnapshotSplits;

    /** Snapshot splits confirmed finished by readers (reported events received). */
    private final Set<String> finishedSplitIds;

    /** True when the whole snapshot phase is done and the incremental split has been assigned. */
    private final boolean incrementalPhase;

    /** The SCN incremental streaming was initially planned to start from. */
    private final long incrementalStartScn;

    /**
     * The SCN of the incremental split as of the last assignment (delivery). On restore this is
     * much more accurate than {@link #incrementalStartScn}: the reader checkpoint carries the
     * even-more-advanced consumption SCN; this value is the fallback when the reader split was
     * assigned but lost before being checkpointed.
     */
    private final long activeIncrementalScn;

    /** The subtask the incremental split was assigned to, -1 when not assigned yet. */
    private final int miningSubtask;

    private final java.util.Map<String, DmTableMeta> capturedTables;

    public void verifyTables(List<DmTableMeta> current) {
        if (capturedTables == null) return; // older serialized checkpoint
        if (current.size() != capturedTables.size() || current.stream().anyMatch(
                t -> !t.equals(capturedTables.get(t.qualifiedName())))) {
            throw new IllegalStateException("DM table list or schema changed since checkpoint. "
                    + "Align the sink and take a fresh snapshot.");
        }
    }

    public DmCdcEnumeratorState(
            List<DmSnapshotSplit> pendingSnapshotSplits,
            List<DmSnapshotSplit> assignedSnapshotSplits,
            Set<String> finishedSplitIds,
            boolean incrementalPhase,
            long incrementalStartScn,
            long activeIncrementalScn,
            int miningSubtask) {
        this(pendingSnapshotSplits, assignedSnapshotSplits, finishedSplitIds, incrementalPhase,
                incrementalStartScn, activeIncrementalScn, miningSubtask, null);
    }

    DmCdcEnumeratorState(
            List<DmSnapshotSplit> pendingSnapshotSplits,
            List<DmSnapshotSplit> assignedSnapshotSplits,
            Set<String> finishedSplitIds,
            boolean incrementalPhase,
            long incrementalStartScn,
            long activeIncrementalScn,
            int miningSubtask,
            List<DmTableMeta> tables) {
        capturedTables = tables == null ? null : tables.stream().collect(
                java.util.stream.Collectors.toMap(DmTableMeta::qualifiedName, t -> t));
        this.pendingSnapshotSplits = new ArrayList<>(pendingSnapshotSplits);
        this.assignedSnapshotSplits = new ArrayList<>(assignedSnapshotSplits);
        this.finishedSplitIds = finishedSplitIds == null ? new HashSet<>() : finishedSplitIds;
        this.incrementalPhase = incrementalPhase;
        this.incrementalStartScn = incrementalStartScn;
        this.activeIncrementalScn = activeIncrementalScn;
        this.miningSubtask = miningSubtask;
    }

    public List<DmSnapshotSplit> getPendingSnapshotSplits() {
        return pendingSnapshotSplits;
    }

    public List<DmSnapshotSplit> getAssignedSnapshotSplits() {
        return assignedSnapshotSplits;
    }

    public Set<String> getFinishedSplitIds() {
        return finishedSplitIds;
    }

    public boolean isIncrementalPhase() {
        return incrementalPhase;
    }

    public long getIncrementalStartScn() {
        return incrementalStartScn;
    }

    public long getActiveIncrementalScn() {
        return activeIncrementalScn;
    }

    public int getMiningSubtask() {
        return miningSubtask;
    }
}
