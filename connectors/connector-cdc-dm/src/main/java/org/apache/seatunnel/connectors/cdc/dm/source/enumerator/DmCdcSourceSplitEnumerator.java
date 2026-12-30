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

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.connectors.cdc.dm.config.DmCdcSourceConfig;
import org.apache.seatunnel.connectors.cdc.dm.source.event.SnapshotSplitFinishedEvent;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmCdcSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmIncrementalSplit;
import org.apache.seatunnel.connectors.cdc.dm.source.split.DmSnapshotSplit;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmJdbcUtils;
import org.apache.seatunnel.connectors.cdc.dm.utils.DmTableMeta;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The DM CDC split enumerator.
 *
 * <p>Phase SNAPSHOT: all {@link DmSnapshotSplit}s are handed out to readers (round-robin) and
 * their lifecycle is tracked in three sets -- pending, assigned, finished. Finished splits are
 * reported by readers via {@link SnapshotSplitFinishedEvent}s; an event that is lost because of
 * a crash is healed on restore by re-assigning the still-"assigned" split (re-reading it is safe
 * under the at-least-once contract).
 *
 * <p>Phase INCREMENTAL: a single {@link DmIncrementalSplit} (LogMiner is session-scoped) is
 * assigned to one subtask; the others are signaled no-more-splits. The SCN the split was last
 * delivered with is remembered ({@code activeIncrementalScn}); restoring never restarts from the
 * initial {@code incrementalStartScn} -- the reader's checkpointed split (with the newest SCN)
 * comes back through {@code addSplitsBack}, and the fallback uses {@code activeIncrementalScn}.
 *
 * <p>The incremental phase of an INITIAL job starts from the snapshot start SCN (the highest
 * archived SCN taken before the snapshot chunks are generated). Changes committed between that
 * SCN and the actual snapshot reads are delivered twice (at-least-once) and absorbed by the
 * required idempotent sink.
 */
@Slf4j
public class DmCdcSourceSplitEnumerator
        implements SourceSplitEnumerator<DmCdcSplit, DmCdcEnumeratorState> {

    private enum Phase {
        SNAPSHOT,
        INCREMENTAL
    }

    private final DmCdcSourceConfig config;
    private final List<DmTableMeta> tableMetas;
    private final SourceSplitEnumerator.Context<DmCdcSplit> context;
    private final DmCdcEnumeratorState restoredState;

    private final Deque<DmSnapshotSplit> pendingSplits = new ArrayDeque<>();
    /** splitId -> split currently held by a reader, not yet confirmed finished. */
    private final Map<String, DmSnapshotSplit> assignedSplits = new HashMap<>();
    private final Set<String> finishedSplitIds = new HashSet<>();
    /** All split ids ever generated in this job (used to detect the snapshot completion). */
    private final Set<String> generatedSplitIds = new HashSet<>();
    /**
     * Split ids restored as "assigned but unfinished" that the engine is expected to hand back
     * via addSplitsBack (engine contract: open -> addSplitsBack -> registerReader -> run).
     * Whatever is still in this set when run() executes never came back (orphaned, e.g. its
     * finish event was lost in a crash) and is re-queued as the fallback.
     */
    private final Set<String> needsReturnSplitIds = new HashSet<>();

    private Phase phase = Phase.SNAPSHOT;
    private long snapshotStartScn = -1L;
    private long incrementalStartScn = -1L;
    /** SCN of the incremental split as of its last delivery. */
    private long activeIncrementalScn = -1L;
    private int miningSubtask = -1;

    /** Incremental split waiting to be delivered (no reader was available at that moment). */
    private DmIncrementalSplit pendingIncremental;
    /** True once the incremental split was returned via addSplitsBack (restore path). */
    private boolean incrementalReceivedBack = false;
    /** True once this enumerator delivered an incremental split itself (avoids duplicates). */
    private boolean incrementalDelivered = false;

    public DmCdcSourceSplitEnumerator(
            DmCdcSourceConfig config,
            List<DmTableMeta> tableMetas,
            SourceSplitEnumerator.Context<DmCdcSplit> context) {
        this(config, tableMetas, context, null);
    }

    public DmCdcSourceSplitEnumerator(
            DmCdcSourceConfig config,
            List<DmTableMeta> tableMetas,
            SourceSplitEnumerator.Context<DmCdcSplit> context,
            DmCdcEnumeratorState restoredState) {
        this.config = config;
        this.tableMetas = tableMetas;
        this.context = context;
        this.restoredState = restoredState;
        // Restore bookkeeping happens HERE, not in run(): the engine may call addSplitsBack
        // (the authoritative return of a reader's splits) at any point between open() and
        // run(), and the needsReturn bookkeeping must already be in place by then.
        if (restoredState != null) {
            initFromRestoredState(restoredState);
        }
    }

    private void initFromRestoredState(DmCdcEnumeratorState state) {
        state.verifyTables(tableMetas);
        finishedSplitIds.addAll(state.getFinishedSplitIds());
        // rebuild the "generated" universe from everything this job ever knew about
        generatedSplitIds.addAll(state.getFinishedSplitIds());
        for (DmSnapshotSplit split : state.getPendingSnapshotSplits()) {
            generatedSplitIds.add(split.splitId());
            pendingSplits.add(split);
        }
        // assigned-but-unfinished splits: the engine hands the reader's copies back via
        // addSplitsBack; those that never come back are re-queued as orphans in run()
        for (DmSnapshotSplit split : state.getAssignedSnapshotSplits()) {
            generatedSplitIds.add(split.splitId());
            if (!finishedSplitIds.contains(split.splitId())) {
                assignedSplits.put(split.splitId(), split);
                needsReturnSplitIds.add(split.splitId());
            }
        }
        incrementalStartScn = state.getIncrementalStartScn();
        snapshotStartScn = state.getIncrementalStartScn();
        activeIncrementalScn = state.getActiveIncrementalScn();
        miningSubtask = state.getMiningSubtask();
        phase = state.isIncrementalPhase() ? Phase.INCREMENTAL : Phase.SNAPSHOT;
        log.info(
                "Enumerator restored (constructor): phase={}, pending={}, assignedKnown={}, "
                        + "finished={}, activeIncrementalScn={}, miningSubtask={}.",
                phase,
                pendingSplits.size(),
                state.getAssignedSnapshotSplits().size(),
                finishedSplitIds.size(),
                activeIncrementalScn,
                miningSubtask);
    }

    @Override
    public void open() {
        // nothing to do, connections are opened lazily in run()
    }

    @Override
    public void run() throws Exception {
        if (restoredState != null) {
            // bookkeeping was initialized in the constructor, so addSplitsBack calls that
            // already happened are reflected; anything still marked needsReturn here came
            // back from no reader — re-queue those splits as orphans (their finish event
            // may have been lost in the crash; re-reading is idempotent)
            if (!needsReturnSplitIds.isEmpty()) {
                log.info(
                        "{} restored assigned split(s) were not returned by the engine, "
                                + "re-queueing them: {}",
                        needsReturnSplitIds.size(),
                        needsReturnSplitIds);
                for (String splitId : new ArrayList<>(needsReturnSplitIds)) {
                    DmSnapshotSplit split = assignedSplits.remove(splitId);
                    if (split != null && !finishedSplitIds.contains(splitId)) {
                        pendingSplits.add(split);
                    }
                    needsReturnSplitIds.remove(splitId);
                }
            }
            assignPendingToReaders();
        } else {
            startFresh();
        }
        deliverRestoreFallbackIfNeeded();
    }

    private void startFresh() throws SQLException {
        // SCN startup needs no database access, everything else resolves its position from
        // the instance first (and fails fast on a misconfigured dm.ini)
        if (config.getStartupMode() == DmCdcSourceConfig.StartupMode.SCN) {
            Long scn = config.getStartupScn();
            if (scn == null) {
                throw new IllegalArgumentException(
                        "startup.mode = scn requires the option 'startup.scn'.");
            }
            incrementalStartScn = scn;
            startIncrementalPhase();
            return;
        }
        try (Connection connection = DmJdbcUtils.openConnection(config)) {
            // fail fast on a misconfigured instance instead of mining wrong data
            DmJdbcUtils.verifyDmParameters(connection);
            switch (config.getStartupMode()) {
                case INITIAL:
                    // The incremental start must lie at or BEFORE the oldest change that the
                    // snapshot cannot see: a transaction opened before the job and still
                    // uncommitted at snapshot time is invisible to the snapshot reads AND its
                    // DML records sit before the current position, so starting there would
                    // lose them forever when they commit later. The start is moved back to
                    // min(current, oldest active transaction start, lookback boundary).
                    long currentScn = DmJdbcUtils.getCurrentArchivedScn(connection);
                    snapshotStartScn = resolveSnapshotStartScn(connection, currentScn);
                    incrementalStartScn = snapshotStartScn;
                    List<DmSnapshotSplit> splits =
                            new DmSnapshotSplitGenerator(config, tableMetas).generate();
                    for (DmSnapshotSplit split : splits) {
                        generatedSplitIds.add(split.splitId());
                        pendingSplits.add(split);
                    }
                    phase = Phase.SNAPSHOT;
                    log.info(
                            "Snapshot phase starts: {} splits, incremental phase will start from SCN {}.",
                            splits.size(),
                            snapshotStartScn);
                    assignPendingToReaders();
                    break;
                case LATEST:
                    // current write LSN: stream only changes committed after the job starts
                    incrementalStartScn = DmJdbcUtils.getCurrentScn(connection);
                    startIncrementalPhase();
                    break;
                case TIMESTAMP:
                    Long ts = config.getStartupTimestamp();
                    if (ts == null) {
                        throw new IllegalArgumentException(
                                "startup.mode = timestamp requires the option 'startup.timestamp'.");
                    }
                    incrementalStartScn = DmJdbcUtils.findScnByTimestamp(connection, ts);
                    log.info(
                            "startup.mode = TIMESTAMP resolved to archived log starting at SCN {}.",
                            incrementalStartScn);
                    startIncrementalPhase();
                    break;
                default:
                    throw new IllegalStateException(
                            "Unsupported startup mode: " + config.getStartupMode());
            }
        }
    }

    /** Strict mode requires the archive containing the earliest active transaction. */
    private long resolveSnapshotStartScn(Connection connection, long currentScn) throws SQLException {
        if (currentScn <= 0) throw new SQLException("INITIAL requires a usable archive before snapshot");
        long start = currentScn;
        long oldestActiveTxn = DmJdbcUtils.getOldestActiveTransactionScn(connection);
        if (oldestActiveTxn < 0 && config.isSnapshotStrict()) {
            throw new SQLException("Cannot verify V$TRX.START_LSN. Check CDC account permissions.");
        }
        if (oldestActiveTxn > 0 && oldestActiveTxn < start) {
            start = oldestActiveTxn;
            log.info(
                    "Oldest active transaction starts at SCN {} — moving the incremental start "
                            + "back from {} to cover it completely.",
                    oldestActiveTxn,
                    currentScn);
        } else if (oldestActiveTxn < 0) {
            log.warn("Active transaction probe failed. Limited archive lookback cannot guarantee completeness.");
            // V$TRX probe unavailable (or no active transaction): bounded lookback as the safety
            // net for transactions that started before the job but are invisible to the probe
            int lookback = Math.max(0, config.getSnapshotLookbackFiles());
            if (lookback > 0) {
                long lookbackScn = DmJdbcUtils.lookbackArchivedScn(connection, currentScn, lookback);
                if (lookbackScn > 0 && lookbackScn < start) {
                    start = lookbackScn;
                    log.info(
                            "Active-transaction start position unavailable; stepped the incremental "
                                    + "start back {} archived file(s) to SCN {} (lookback safety net, "
                                    + "snapshot.logminer.lookback-files).",
                            lookback,
                            lookbackScn);
                }
            }
        }
        long earliest = DmJdbcUtils.getEarliestArchivedScn(connection);
        if (earliest <= 0) throw new SQLException("No retained archive at snapshot start");
        if (start < earliest) {
            if (config.isSnapshotStrict()) {
                throw new SQLException("Required SCN " + start + " precedes earliest retained SCN " + earliest);
            }
            log.warn(
                    "Safe incremental start SCN {} precedes the oldest archived log (SCN {}); "
                            + "clamping to it. A transaction opened before that archive boundary may "
                            + "still be lost — increase the archive retention and retry if this "
                            + "matters for your data.",
                    start,
                    earliest);
            start = earliest;
        }
        return start;
    }

    /** Hands all pending snapshot splits out to the registered readers, round-robin. */
    private void deliverSnapshot(int subtask, DmSnapshotSplit split) {
        DmSnapshotSplit delivery = split.nextDelivery();
        assignedSplits.put(delivery.splitId(), delivery);
        context.assignSplit(subtask, delivery);
    }

    private void assignPendingToReaders() {
        Set<Integer> readers = context.registeredReaders();
        if (readers.isEmpty()) {
            // readers register before run() per the SeaTunnel contract; be defensive anyway
            return;
        }
        List<Integer> readerIds = new ArrayList<>(readers);
        int i = 0;
        while (!pendingSplits.isEmpty()) {
            int subtask = readerIds.get(i % readerIds.size());
            DmSnapshotSplit split = pendingSplits.poll();
            deliverSnapshot(subtask, split);
            i++;
        }
    }

    private void startIncrementalPhase() {
        phase = Phase.INCREMENTAL;
        DmIncrementalSplit split = new DmIncrementalSplit(tableMetas, incrementalStartScn);
        Set<Integer> readers = context.registeredReaders();
        if (readers.contains(0)) {
            deliverIncrementalSplit(0, split);
        } else if (!readers.isEmpty()) {
            // pick any registered reader as the mining subtask
            deliverIncrementalSplit(readers.iterator().next(), split);
        } else {
            // no reader registered yet: the split is handed out later via
            // registerReader/handleSplitRequest
            pendingIncremental = split;
            return;
        }
        log.info("Incremental phase started from SCN {}.", incrementalStartScn);
    }

    private void deliverIncrementalSplit(int subtask, DmIncrementalSplit split) {
        miningSubtask = subtask;
        activeIncrementalScn = Math.max(activeIncrementalScn, split.getCurrentScn());
        incrementalDelivered = true;
        context.assignSplit(subtask, split);
        signalOthersNoMoreSplits();
    }

    private void signalOthersNoMoreSplits() {
        if (miningSubtask < 0) {
            return;
        }
        for (int subtask : context.registeredReaders()) {
            if (subtask != miningSubtask) {
                context.signalNoMoreSplits(subtask);
            }
        }
    }

    /**
     * Delivers the restore fallback split when the engine did not return the reader's split.
     * Only runs on a restored job: a fresh job has delivered its split in
     * startIncrementalPhase, and a second delivery would duplicate the mining stream.
     */
    private void deliverRestoreFallbackIfNeeded() {
        if (restoredState == null) {
            // fresh start: startIncrementalPhase already delivered (or parked) the split
            return;
        }
        if (phase != Phase.INCREMENTAL
                || incrementalReceivedBack
                || incrementalDelivered
                || pendingIncremental != null) {
            return;
        }
        long scn = activeIncrementalScn > 0 ? activeIncrementalScn : incrementalStartScn;
        DmIncrementalSplit split = new DmIncrementalSplit(tableMetas, scn);
        Set<Integer> readers = context.registeredReaders();
        if (readers.isEmpty()) {
            pendingIncremental = split;
            return;
        }
        int subtask = readers.contains(miningSubtask) ? miningSubtask : readers.iterator().next();
        deliverIncrementalSplit(subtask, split);
        log.warn(
                "Incremental split was not returned via addSplitsBack; a fallback split from SCN {} "
                        + "(last delivery SCN) was assigned. Rows between this SCN and the newest "
                        + "checkpointed SCN may be delivered twice.",
                scn);
    }

    @Override
    public void addSplitsBack(List<DmCdcSplit> splits, int subtaskId) {
        for (DmCdcSplit split : splits) {
            if (split.getKind() == DmCdcSplit.SplitKind.SNAPSHOT) {
                DmSnapshotSplit snapshotSplit = (DmSnapshotSplit) split;
                generatedSplitIds.add(snapshotSplit.splitId());
                if (finishedSplitIds.contains(snapshotSplit.splitId())) {
                    continue;
                }
                DmSnapshotSplit active = assignedSplits.get(snapshotSplit.splitId());
                if (active != null && !java.util.Objects.equals(
                        active.deliveryId(), snapshotSplit.deliveryId())) {
                    continue; // late return from an older attempt
                }
                needsReturnSplitIds.remove(snapshotSplit.splitId());
                removePendingCopy(snapshotSplit.splitId());
                assignedSplits.remove(snapshotSplit.splitId());
                Set<Integer> readers = context.registeredReaders();
                if (readers.isEmpty()) {
                    pendingSplits.add(snapshotSplit);
                } else {
                    deliverSnapshot(readers.contains(subtaskId) ? subtaskId : readers.iterator().next(),
                            snapshotSplit);
                }
            } else {
                DmIncrementalSplit incoming = (DmIncrementalSplit) split;
                incrementalReceivedBack = true;
                long incomingScn = incoming.getCurrentScn();
                if (pendingIncremental != null) {
                    // a split is parked because no reader existed when it was created: the
                    // checkpointed state wins when it is ahead, so upgrade the parked copy
                    if (pendingIncremental.getCurrentScn() < incomingScn) {
                        log.info(
                                "Upgrading parked incremental split: SCN {} -> {} (late "
                                        + "addSplitsBack carried newer checkpoint state).",
                                pendingIncremental.getCurrentScn(),
                                incomingScn);
                        pendingIncremental = incoming;
                    }
                    return;
                }
                if (incrementalDelivered && context.registeredReaders().contains(miningSubtask)
                        && incomingScn <= activeIncrementalScn) {
                    // late return of state already covered by our own delivery: the mining
                    // reader's live position is at/after activeIncrementalScn, so delivering
                    // this copy elsewhere would start a SECOND mining stream — absorb it
                    log.info(
                            "Absorbing late-returned incremental split (SCN {}) at or behind the "
                                    + "delivered position {}; the mining reader on subtask {} is "
                                    + "already at or beyond it.",
                            incomingScn,
                            activeIncrementalScn,
                            miningSubtask);
                    signalOthersNoMoreSplits();
                    return;
                }
                // deliver to the subtask already mining (in-place replacement by the newer-SCN
                // rule), else to the returning subtask, else to any registered reader
                Integer target = null;
                if (incrementalDelivered && context.registeredReaders().contains(miningSubtask)) {
                    target = miningSubtask;
                } else if (context.registeredReaders().contains(subtaskId)) {
                    target = subtaskId;
                } else if (!context.registeredReaders().isEmpty()) {
                    target = context.registeredReaders().iterator().next();
                }
                if (target != null) {
                    deliverIncrementalSplit(target, incoming);
                } else {
                    incrementalDelivered = false;
                    pendingIncremental = incoming;
                }
            }
        }
    }

    /** Drops a duplicate copy of the split from the pending queue (by splitId). */
    private void removePendingCopy(String splitId) {
        pendingSplits.removeIf(split -> split.splitId().equals(splitId));
    }

    @Override
    public int currentUnassignedSplitSize() {
        return pendingSplits.size() + (pendingIncremental != null ? 1 : 0);
    }

    @Override
    public void handleSplitRequest(int subtaskId) {
        if (pendingIncremental != null && phase == Phase.INCREMENTAL) {
            DmIncrementalSplit split = pendingIncremental;
            pendingIncremental = null;
            if (incrementalDelivered && context.registeredReaders().contains(miningSubtask)) {
                // exactly one mining stream: the requester idles instead of starting a second
                context.signalNoMoreSplits(subtaskId);
                return;
            }
            deliverIncrementalSplit(subtaskId, split);
            return;
        }
        if (!pendingSplits.isEmpty()) {
            DmSnapshotSplit split = pendingSplits.poll();
            deliverSnapshot(subtaskId, split);
        }
        // when nothing is left the reader idles until the phase switch or no-more-splits
    }

    @Override
    public void registerReader(int subtaskId) {
        // flush snapshot splits that piled up while no reader was registered (readers may
        // register after run() on some engine versions; without this flush they would never
        // be handed out and every participant would idle)
        if (phase == Phase.SNAPSHOT && !pendingSplits.isEmpty()) {
            assignPendingToReaders();
        }
        if (pendingIncremental != null && phase == Phase.INCREMENTAL) {
            DmIncrementalSplit split = pendingIncremental;
            pendingIncremental = null;
            if (incrementalDelivered && context.registeredReaders().contains(miningSubtask)) {
                // a miner is already running on its canonical subtask; do not start a second
                // stream on a late-registering subtask
                log.info(
                        "Incremental split already delivered to subtask {}; registering subtask {} "
                                + "stays idle.",
                        miningSubtask,
                        subtaskId);
                context.signalNoMoreSplits(subtaskId);
                return;
            }
            deliverIncrementalSplit(subtaskId, split);
        } else if (pendingIncremental != null) {
            // snapshot phase: a delayed incremental split cannot happen, defensive only
            log.debug("Pending incremental split ignored during snapshot phase.");
        } else if (phase == Phase.INCREMENTAL) {
            deliverRestoreFallbackIfNeeded();
        }
    }

    @Override
    public void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof SnapshotSplitFinishedEvent) {
            SnapshotSplitFinishedEvent event = (SnapshotSplitFinishedEvent) sourceEvent;
            for (String splitId : event.getFinishedSplitIds()) {
                DmSnapshotSplit active = assignedSplits.get(splitId);
                if (active == null || !java.util.Objects.equals(active.deliveryId(), event.getDeliveryId())) {
                    continue;
                }
                finishedSplitIds.add(splitId);
                assignedSplits.remove(splitId);
            }
            log.info(
                    "Subtask {} finished {} snapshot splits, total finished {}/{}.",
                    subtaskId,
                    event.getFinishedSplitIds().size(),
                    finishedSplitIds.size(),
                    generatedSplitIds.size());
            if (phase == Phase.SNAPSHOT && finishedSplitIds.containsAll(generatedSplitIds)) {
                log.info(
                        "All {} snapshot splits finished, switching to incremental phase.",
                        generatedSplitIds.size());
                startIncrementalPhase();
            }
            return;
        }
        if (phase == Phase.INCREMENTAL) {
            deliverRestoreFallbackIfNeeded();
        }
    }

    @Override
    public DmCdcEnumeratorState snapshotState(long checkpointId) {
        return new DmCdcEnumeratorState(
                new ArrayList<>(pendingSplits),
                new ArrayList<>(assignedSplits.values()),
                new HashSet<>(finishedSplitIds),
                phase == Phase.INCREMENTAL,
                incrementalStartScn,
                activeIncrementalScn,
                miningSubtask,
                tableMetas);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // no extra work: the split objects themselves carry the SCN to resume from
    }

    @Override
    public void close() throws IOException {
        // nothing to release
    }
}
