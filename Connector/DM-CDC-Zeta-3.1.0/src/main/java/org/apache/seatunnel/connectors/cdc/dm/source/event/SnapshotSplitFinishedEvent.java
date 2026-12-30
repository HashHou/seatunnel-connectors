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

package org.apache.seatunnel.connectors.cdc.dm.source.event;

import org.apache.seatunnel.api.source.SourceEvent;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * Sent from a reader to the enumerator when the reader has finished all snapshot splits assigned
 * to it, so the enumerator can decide whether the whole snapshot phase is done.
 */
public class SnapshotSplitFinishedEvent implements SourceEvent, Serializable {

    private static final long serialVersionUID = 1L;

    private final List<String> finishedSplitIds;

    private final String deliveryId;

    public String getDeliveryId() {
        return deliveryId;
    }

    public SnapshotSplitFinishedEvent(List<String> finishedSplitIds, String deliveryId) {
        this.deliveryId = deliveryId;
        this.finishedSplitIds = new ArrayList<>(finishedSplitIds);
    }

    public List<String> getFinishedSplitIds() {
        return finishedSplitIds;
    }
}
