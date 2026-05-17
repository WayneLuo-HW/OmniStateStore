/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.huawei.falcon.metrics;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * State operation metrics collector for OmniStateStore.
 *
 * <p>This class collects statistics about State operations including:
 * <ul>
 *   <li>ValueState: read, write, delete</li>
 *   <li>MapState: read, write, delete, rangeQuery, merge</li>
 *   <li>ListState: read, write, delete</li>
 *   <li>PriorityQueue: poll, add, remove</li>
 * </ul>
 *
 * <p>Usage:
 * <pre>
 *   StateOperationMetrics.recordValueStateRead(timeNanos);
 *   StateOperationMetrics.recordMapStateWrite(timeNanos);
 *   StateOperationMetrics.printSummary();
 *   StateOperationMetrics.exportToCsv(true);
 * </pre>
 *
 * @since 2026-05-11
 */
public class StateOperationMetrics {

    // ==================== ValueState Counters ====================
    private static final AtomicLong valueStateReads = new AtomicLong(0);
    private static final AtomicLong valueStateWrites = new AtomicLong(0);
    private static final AtomicLong valueStateDeletes = new AtomicLong(0);

    // ==================== ValueState Time (nanos) ====================
    private static final AtomicLong valueStateReadTimeNanos = new AtomicLong(0);
    private static final AtomicLong valueStateWriteTimeNanos = new AtomicLong(0);
    private static final AtomicLong valueStateDeleteTimeNanos = new AtomicLong(0);

    // ==================== MapState Counters ====================
    private static final AtomicLong mapStateReads = new AtomicLong(0);
    private static final AtomicLong mapStateWrites = new AtomicLong(0);
    private static final AtomicLong mapStateDeletes = new AtomicLong(0);
    private static final AtomicLong mapStateRangeQueries = new AtomicLong(0);
    private static final AtomicLong mapStateMerges = new AtomicLong(0);
    private static final AtomicLong mapStateIterators = new AtomicLong(0);
    private static final AtomicLong mapStateClears = new AtomicLong(0);

    // ==================== MapState Time (nanos) ====================
    private static final AtomicLong mapStateReadTimeNanos = new AtomicLong(0);
    private static final AtomicLong mapStateWriteTimeNanos = new AtomicLong(0);
    private static final AtomicLong mapStateDeleteTimeNanos = new AtomicLong(0);
    private static final AtomicLong mapStateRangeQueryTimeNanos = new AtomicLong(0);
    private static final AtomicLong mapStateMergeTimeNanos = new AtomicLong(0);

    // ==================== ListState Counters ====================
    private static final AtomicLong listStateReads = new AtomicLong(0);
    private static final AtomicLong listStateWrites = new AtomicLong(0);
    private static final AtomicLong listStateDeletes = new AtomicLong(0);
    private static final AtomicLong listStateAdds = new AtomicLong(0);
    private static final AtomicLong listStateClears = new AtomicLong(0);

    // ==================== ListState Time (nanos) ====================
    private static final AtomicLong listStateReadTimeNanos = new AtomicLong(0);
    private static final AtomicLong listStateWriteTimeNanos = new AtomicLong(0);
    private static final AtomicLong listStateDeleteTimeNanos = new AtomicLong(0);
    private static final AtomicLong listStateAddTimeNanos = new AtomicLong(0);
    private static final AtomicLong listStateClearTimeNanos = new AtomicLong(0);

    // ==================== PriorityQueue Counters ====================
    private static final AtomicLong priorityQueuePolls = new AtomicLong(0);
    private static final AtomicLong priorityQueueAdds = new AtomicLong(0);
    private static final AtomicLong priorityQueueRemoves = new AtomicLong(0);

    // ==================== PriorityQueue Time (nanos) ====================
    private static final AtomicLong priorityQueuePollTimeNanos = new AtomicLong(0);
    private static final AtomicLong priorityQueueAddTimeNanos = new AtomicLong(0);
    private static final AtomicLong priorityQueueRemoveTimeNanos = new AtomicLong(0);

    // ==================== Aggregated Counters ====================
    private static final AtomicLong totalStateReads = new AtomicLong(0);
    private static final AtomicLong totalStateWrites = new AtomicLong(0);
    private static final AtomicLong totalStateDeletes = new AtomicLong(0);
    private static final AtomicLong totalStateOperations = new AtomicLong(0);
    private static final AtomicLong totalTimeNanos = new AtomicLong(0);

    // ==================== Query Context ====================
    private static volatile String currentQuery = "unknown";
    private static volatile long sessionStartTime = System.currentTimeMillis();

    // ==================== Per-Query Metrics (方案B) ====================
    private static final ConcurrentHashMap<String, QueryMetrics> queryMetricsMap =
            new ConcurrentHashMap<>();

    // ==================== ValueState Methods ====================

    /**
     * Records a ValueState read operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordValueStateRead(long timeNanos) {
        valueStateReads.incrementAndGet();
        valueStateReadTimeNanos.addAndGet(timeNanos);
        totalStateReads.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.vsReads.incrementAndGet();
            qm.vsReadTimeNanos.addAndGet(timeNanos);
            qm.totalReads.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordValueStateRead(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.vsReads.incrementAndGet();
        qm.vsReadTimeNanos.addAndGet(timeNanos);
        qm.totalReads.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a ValueState write operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordValueStateWrite(long timeNanos) {
        valueStateWrites.incrementAndGet();
        valueStateWriteTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.vsWrites.incrementAndGet();
            qm.vsWriteTimeNanos.addAndGet(timeNanos);
            qm.totalWrites.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordValueStateWrite(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.vsWrites.incrementAndGet();
        qm.vsWriteTimeNanos.addAndGet(timeNanos);
        qm.totalWrites.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a ValueState delete operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordValueStateDelete(long timeNanos) {
        valueStateDeletes.incrementAndGet();
        valueStateDeleteTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.vsDeletes.incrementAndGet();
            qm.vsDeleteTimeNanos.addAndGet(timeNanos);
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordValueStateDelete(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.vsDeletes.incrementAndGet();
        qm.vsDeleteTimeNanos.addAndGet(timeNanos);
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    // ==================== MapState Methods ====================

    /**
     * Records a MapState read operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateRead(long timeNanos) {
        mapStateReads.incrementAndGet();
        mapStateReadTimeNanos.addAndGet(timeNanos);
        totalStateReads.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msReads.incrementAndGet();
            qm.msReadTimeNanos.addAndGet(timeNanos);
            qm.totalReads.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateRead(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msReads.incrementAndGet();
        qm.msReadTimeNanos.addAndGet(timeNanos);
        qm.totalReads.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState write operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateWrite(long timeNanos) {
        mapStateWrites.incrementAndGet();
        mapStateWriteTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msWrites.incrementAndGet();
            qm.msWriteTimeNanos.addAndGet(timeNanos);
            qm.totalWrites.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateWrite(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msWrites.incrementAndGet();
        qm.msWriteTimeNanos.addAndGet(timeNanos);
        qm.totalWrites.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState delete operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateDelete(long timeNanos) {
        mapStateDeletes.incrementAndGet();
        mapStateDeleteTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msDeletes.incrementAndGet();
            qm.msDeleteTimeNanos.addAndGet(timeNanos);
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateDelete(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msDeletes.incrementAndGet();
        qm.msDeleteTimeNanos.addAndGet(timeNanos);
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState range query operation (loadCache).
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateRangeQuery(long timeNanos) {
        mapStateRangeQueries.incrementAndGet();
        mapStateRangeQueryTimeNanos.addAndGet(timeNanos);
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msRangeQueries.incrementAndGet();
            qm.msRangeQueryTimeNanos.addAndGet(timeNanos);
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateRangeQuery(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msRangeQueries.incrementAndGet();
        qm.msRangeQueryTimeNanos.addAndGet(timeNanos);
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState merge operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateMerge(long timeNanos) {
        mapStateMerges.incrementAndGet();
        mapStateMergeTimeNanos.addAndGet(timeNanos);
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msMerges.incrementAndGet();
            qm.msMergeTimeNanos.addAndGet(timeNanos);
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateMerge(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msMerges.incrementAndGet();
        qm.msMergeTimeNanos.addAndGet(timeNanos);
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState iterator creation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateIterator(long timeNanos) {
        mapStateIterators.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msIterators.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateIterator(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msIterators.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a MapState clear operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateClear(long timeNanos) {
        mapStateClears.incrementAndGet();
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.msClears.incrementAndGet();
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordMapStateClear(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.msClears.incrementAndGet();
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    // ==================== ListState Methods ====================

    /**
     * Records a ListState read operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordListStateRead(long timeNanos) {
        listStateReads.incrementAndGet();
        listStateReadTimeNanos.addAndGet(timeNanos);
        totalStateReads.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.lsReads.incrementAndGet();
            qm.lsReadTimeNanos.addAndGet(timeNanos);
            qm.totalReads.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordListStateRead(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.lsReads.incrementAndGet();
        qm.lsReadTimeNanos.addAndGet(timeNanos);
        qm.totalReads.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a ListState write operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordListStateWrite(long timeNanos) {
        listStateWrites.incrementAndGet();
        listStateWriteTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.lsWrites.incrementAndGet();
            qm.lsWriteTimeNanos.addAndGet(timeNanos);
            qm.totalWrites.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordListStateWrite(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.lsWrites.incrementAndGet();
        qm.lsWriteTimeNanos.addAndGet(timeNanos);
        qm.totalWrites.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a ListState delete operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordListStateDelete(long timeNanos) {
        listStateDeletes.incrementAndGet();
        listStateDeleteTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.lsDeletes.incrementAndGet();
            qm.lsDeleteTimeNanos.addAndGet(timeNanos);
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordListStateDelete(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.lsDeletes.incrementAndGet();
        qm.lsDeleteTimeNanos.addAndGet(timeNanos);
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    public static void recordListStateAdd(long timeNanos) {
        listStateAdds.incrementAndGet();
        listStateAddTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.lsAdds.incrementAndGet();
            qm.lsAddTimeNanos.addAndGet(timeNanos);
            qm.totalWrites.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordListStateAdd(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.lsAdds.incrementAndGet();
        qm.lsAddTimeNanos.addAndGet(timeNanos);
        qm.totalWrites.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    public static void recordListStateClear(long timeNanos) {
        listStateClears.incrementAndGet();
        listStateClearTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.lsClears.incrementAndGet();
            qm.lsClearTimeNanos.addAndGet(timeNanos);
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordListStateClear(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.lsClears.incrementAndGet();
        qm.lsClearTimeNanos.addAndGet(timeNanos);
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    // ==================== PriorityQueue Methods ====================

    /**
     * Records a PriorityQueue poll (read) operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordPriorityQueuePoll(long timeNanos) {
        priorityQueuePolls.incrementAndGet();
        priorityQueuePollTimeNanos.addAndGet(timeNanos);
        totalStateReads.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.pqPolls.incrementAndGet();
            qm.pqPollTimeNanos.addAndGet(timeNanos);
            qm.totalReads.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordPriorityQueuePoll(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.pqPolls.incrementAndGet();
        qm.pqPollTimeNanos.addAndGet(timeNanos);
        qm.totalReads.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    public static void recordPriorityQueueAdd(long timeNanos) {
        priorityQueueAdds.incrementAndGet();
        priorityQueueAddTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.pqAdds.incrementAndGet();
            qm.pqAddTimeNanos.addAndGet(timeNanos);
            qm.totalWrites.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordPriorityQueueAdd(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.pqAdds.incrementAndGet();
        qm.pqAddTimeNanos.addAndGet(timeNanos);
        qm.totalWrites.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    public static void recordPriorityQueueRemove(long timeNanos) {
        priorityQueueRemoves.incrementAndGet();
        priorityQueueRemoveTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
        syncToQueryBucket(qm -> {
            qm.pqRemoves.incrementAndGet();
            qm.pqRemoveTimeNanos.addAndGet(timeNanos);
            qm.totalDeletes.incrementAndGet();
            qm.totalOps.incrementAndGet();
            qm.totalTimeNanos.addAndGet(timeNanos);
        });
    }

    public static void recordPriorityQueueRemove(long timeNanos, String queryName) {
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(queryName, k -> new QueryMetrics());
        qm.pqRemoves.incrementAndGet();
        qm.pqRemoveTimeNanos.addAndGet(timeNanos);
        qm.totalDeletes.incrementAndGet();
        qm.totalOps.incrementAndGet();
        qm.totalTimeNanos.addAndGet(timeNanos);
    }

    // ==================== Query Context Methods ====================

    /**
     * Sets the current query name for metric attribution.
     *
     * @param queryName The name of the current query (e.g., "q4", "q5")
     */
    public static void setCurrentQuery(String queryName) {
        currentQuery = queryName;
        sessionStartTime = System.currentTimeMillis();
    }

    /**
     * Gets the current query name.
     *
     * @return The current query name
     */
    public static String getCurrentQuery() {
        return currentQuery;
    }

    // ==================== QueryMetrics Inner Class (方案B) ====================

    /**
     * Per-query metrics bucket. All fields mirror the global counters so that
     * each query's statistics can be viewed independently.
     */
    public static class QueryMetrics {
        // === ValueState ===
        private final AtomicLong vsReads = new AtomicLong(0);
        private final AtomicLong vsWrites = new AtomicLong(0);
        private final AtomicLong vsDeletes = new AtomicLong(0);
        private final AtomicLong vsReadTimeNanos = new AtomicLong(0);
        private final AtomicLong vsWriteTimeNanos = new AtomicLong(0);
        private final AtomicLong vsDeleteTimeNanos = new AtomicLong(0);

        // === MapState ===
        private final AtomicLong msReads = new AtomicLong(0);
        private final AtomicLong msWrites = new AtomicLong(0);
        private final AtomicLong msDeletes = new AtomicLong(0);
        private final AtomicLong msRangeQueries = new AtomicLong(0);
        private final AtomicLong msMerges = new AtomicLong(0);
        private final AtomicLong msIterators = new AtomicLong(0);
        private final AtomicLong msClears = new AtomicLong(0);
        private final AtomicLong msReadTimeNanos = new AtomicLong(0);
        private final AtomicLong msWriteTimeNanos = new AtomicLong(0);
        private final AtomicLong msDeleteTimeNanos = new AtomicLong(0);
        private final AtomicLong msRangeQueryTimeNanos = new AtomicLong(0);
        private final AtomicLong msMergeTimeNanos = new AtomicLong(0);

        // === ListState ===
        private final AtomicLong lsReads = new AtomicLong(0);
        private final AtomicLong lsWrites = new AtomicLong(0);
        private final AtomicLong lsAdds = new AtomicLong(0);
        private final AtomicLong lsDeletes = new AtomicLong(0);
        private final AtomicLong lsClears = new AtomicLong(0);
        private final AtomicLong lsReadTimeNanos = new AtomicLong(0);
        private final AtomicLong lsWriteTimeNanos = new AtomicLong(0);
        private final AtomicLong lsAddTimeNanos = new AtomicLong(0);
        private final AtomicLong lsDeleteTimeNanos = new AtomicLong(0);
        private final AtomicLong lsClearTimeNanos = new AtomicLong(0);

        // === PriorityQueue ===
        private final AtomicLong pqPolls = new AtomicLong(0);
        private final AtomicLong pqAdds = new AtomicLong(0);
        private final AtomicLong pqRemoves = new AtomicLong(0);
        private final AtomicLong pqPollTimeNanos = new AtomicLong(0);
        private final AtomicLong pqAddTimeNanos = new AtomicLong(0);
        private final AtomicLong pqRemoveTimeNanos = new AtomicLong(0);

        // === Aggregated ===
        private final AtomicLong totalReads = new AtomicLong(0);
        private final AtomicLong totalWrites = new AtomicLong(0);
        private final AtomicLong totalDeletes = new AtomicLong(0);
        private final AtomicLong totalOps = new AtomicLong(0);
        private final AtomicLong totalTimeNanos = new AtomicLong(0);

        public void reset() {
            vsReads.set(0); vsWrites.set(0); vsDeletes.set(0);
            vsReadTimeNanos.set(0); vsWriteTimeNanos.set(0); vsDeleteTimeNanos.set(0);
            msReads.set(0); msWrites.set(0); msDeletes.set(0); msRangeQueries.set(0);
            msMerges.set(0); msIterators.set(0); msClears.set(0);
            msReadTimeNanos.set(0); msWriteTimeNanos.set(0); msDeleteTimeNanos.set(0);
            msRangeQueryTimeNanos.set(0); msMergeTimeNanos.set(0);
            lsReads.set(0); lsWrites.set(0); lsAdds.set(0); lsDeletes.set(0); lsClears.set(0);
            lsReadTimeNanos.set(0); lsWriteTimeNanos.set(0); lsAddTimeNanos.set(0);
            lsDeleteTimeNanos.set(0); lsClearTimeNanos.set(0);
            pqPolls.set(0); pqAdds.set(0); pqRemoves.set(0);
            pqPollTimeNanos.set(0); pqAddTimeNanos.set(0); pqRemoveTimeNanos.set(0);
            totalReads.set(0); totalWrites.set(0); totalDeletes.set(0);
            totalOps.set(0); totalTimeNanos.set(0);
        }

        public Map<String, Long> toMap() {
            Map<String, Long> map = new java.util.HashMap<>();
            map.put("vsReads", vsReads.get());
            map.put("vsWrites", vsWrites.get());
            map.put("vsDeletes", vsDeletes.get());
            map.put("vsReadTimeNanos", vsReadTimeNanos.get());
            map.put("vsWriteTimeNanos", vsWriteTimeNanos.get());
            map.put("vsDeleteTimeNanos", vsDeleteTimeNanos.get());
            map.put("msReads", msReads.get());
            map.put("msWrites", msWrites.get());
            map.put("msDeletes", msDeletes.get());
            map.put("msRangeQueries", msRangeQueries.get());
            map.put("msMerges", msMerges.get());
            map.put("msIterators", msIterators.get());
            map.put("msClears", msClears.get());
            map.put("msReadTimeNanos", msReadTimeNanos.get());
            map.put("msWriteTimeNanos", msWriteTimeNanos.get());
            map.put("msDeleteTimeNanos", msDeleteTimeNanos.get());
            map.put("msRangeQueryTimeNanos", msRangeQueryTimeNanos.get());
            map.put("msMergeTimeNanos", msMergeTimeNanos.get());
            map.put("lsReads", lsReads.get());
            map.put("lsWrites", lsWrites.get());
            map.put("lsAdds", lsAdds.get());
            map.put("lsDeletes", lsDeletes.get());
            map.put("lsClears", lsClears.get());
            map.put("lsReadTimeNanos", lsReadTimeNanos.get());
            map.put("lsWriteTimeNanos", lsWriteTimeNanos.get());
            map.put("lsAddTimeNanos", lsAddTimeNanos.get());
            map.put("lsDeleteTimeNanos", lsDeleteTimeNanos.get());
            map.put("lsClearTimeNanos", lsClearTimeNanos.get());
            map.put("pqPolls", pqPolls.get());
            map.put("pqAdds", pqAdds.get());
            map.put("pqRemoves", pqRemoves.get());
            map.put("pqPollTimeNanos", pqPollTimeNanos.get());
            map.put("pqAddTimeNanos", pqAddTimeNanos.get());
            map.put("pqRemoveTimeNanos", pqRemoveTimeNanos.get());
            map.put("totalReads", totalReads.get());
            map.put("totalWrites", totalWrites.get());
            map.put("totalDeletes", totalDeletes.get());
            map.put("totalOps", totalOps.get());
            map.put("totalTimeNanos", totalTimeNanos.get());
            return Collections.unmodifiableMap(map);
        }
    }

    // ==================== syncToQueryBucket Helper (方案B) ====================

    @FunctionalInterface
    private interface QueryMetricsUpdater {
        void accept(QueryMetrics qm);
    }

    private static void syncToQueryBucket(QueryMetricsUpdater updater) {
        String q = currentQuery;
        if (q == null || q.isEmpty()) {
            q = "unknown";
        }
        QueryMetrics qm = queryMetricsMap.computeIfAbsent(q, k -> new QueryMetrics());
        updater.accept(qm);
    }

    // ==================== Per-Query Getter ====================

    /**
     * Returns the query metrics map (read-only view).
     *
     * @return unmodifiable view of all per-query metrics
     */
    public static Map<String, QueryMetrics> getQueryMetricsMap() {
        return Collections.unmodifiableMap(new ConcurrentHashMap<>(queryMetricsMap));
    }

    // ==================== Reset Methods ====================

    /**
     * Resets all metrics counters.
     * Should be called before starting a new benchmark run.
     */
    public static void reset() {
        // ValueState
        valueStateReads.set(0);
        valueStateWrites.set(0);
        valueStateDeletes.set(0);
        valueStateReadTimeNanos.set(0);
        valueStateWriteTimeNanos.set(0);
        valueStateDeleteTimeNanos.set(0);

        // MapState
        mapStateReads.set(0);
        mapStateWrites.set(0);
        mapStateDeletes.set(0);
        mapStateRangeQueries.set(0);
        mapStateMerges.set(0);
        mapStateIterators.set(0);
        mapStateClears.set(0);
        mapStateReadTimeNanos.set(0);
        mapStateWriteTimeNanos.set(0);
        mapStateDeleteTimeNanos.set(0);
        mapStateRangeQueryTimeNanos.set(0);
        mapStateMergeTimeNanos.set(0);

        // ListState
        listStateReads.set(0);
        listStateWrites.set(0);
        listStateAdds.set(0);
        listStateDeletes.set(0);
        listStateClears.set(0);
        listStateReadTimeNanos.set(0);
        listStateWriteTimeNanos.set(0);
        listStateAddTimeNanos.set(0);
        listStateDeleteTimeNanos.set(0);
        listStateClearTimeNanos.set(0);

        // PriorityQueue
        priorityQueuePolls.set(0);
        priorityQueueAdds.set(0);
        priorityQueueRemoves.set(0);
        priorityQueuePollTimeNanos.set(0);
        priorityQueueAddTimeNanos.set(0);
        priorityQueueRemoveTimeNanos.set(0);

        // Aggregated
        totalStateReads.set(0);
        totalStateWrites.set(0);
        totalStateDeletes.set(0);
        totalStateOperations.set(0);
        totalTimeNanos.set(0);

        // Per-query buckets (方案B)
        queryMetricsMap.values().forEach(QueryMetrics::reset);

        sessionStartTime = System.currentTimeMillis();
    }

    // ==================== Getter Methods ====================

    public static long getValueStateReads() { return valueStateReads.get(); }
    public static long getValueStateWrites() { return valueStateWrites.get(); }
    public static long getValueStateDeletes() { return valueStateDeletes.get(); }
    public static long getValueStateReadTimeNanos() { return valueStateReadTimeNanos.get(); }
    public static long getValueStateWriteTimeNanos() { return valueStateWriteTimeNanos.get(); }
    public static long getValueStateDeleteTimeNanos() { return valueStateDeleteTimeNanos.get(); }

    public static long getMapStateReads() { return mapStateReads.get(); }
    public static long getMapStateWrites() { return mapStateWrites.get(); }
    public static long getMapStateDeletes() { return mapStateDeletes.get(); }
    public static long getMapStateRangeQueries() { return mapStateRangeQueries.get(); }
    public static long getMapStateMerges() { return mapStateMerges.get(); }
    public static long getMapStateIterators() { return mapStateIterators.get(); }
    public static long getMapStateReadTimeNanos() { return mapStateReadTimeNanos.get(); }
    public static long getMapStateWriteTimeNanos() { return mapStateWriteTimeNanos.get(); }
    public static long getMapStateDeleteTimeNanos() { return mapStateDeleteTimeNanos.get(); }
    public static long getMapStateRangeQueryTimeNanos() { return mapStateRangeQueryTimeNanos.get(); }
    public static long getMapStateMergeTimeNanos() { return mapStateMergeTimeNanos.get(); }

    public static long getListStateReads() { return listStateReads.get(); }
    public static long getListStateWrites() { return listStateWrites.get(); }
    public static long getListStateAdds() { return listStateAdds.get(); }
    public static long getListStateDeletes() { return listStateDeletes.get(); }
    public static long getListStateClears() { return listStateClears.get(); }
    public static long getListStateReadTimeNanos() { return listStateReadTimeNanos.get(); }
    public static long getListStateWriteTimeNanos() { return listStateWriteTimeNanos.get(); }
    public static long getListStateAddTimeNanos() { return listStateAddTimeNanos.get(); }
    public static long getListStateDeleteTimeNanos() { return listStateDeleteTimeNanos.get(); }
    public static long getListStateClearTimeNanos() { return listStateClearTimeNanos.get(); }

    public static long getPriorityQueuePolls() { return priorityQueuePolls.get(); }
    public static long getPriorityQueueAdds() { return priorityQueueAdds.get(); }
    public static long getPriorityQueueRemoves() { return priorityQueueRemoves.get(); }
    public static long getPriorityQueuePollTimeNanos() { return priorityQueuePollTimeNanos.get(); }
    public static long getPriorityQueueAddTimeNanos() { return priorityQueueAddTimeNanos.get(); }
    public static long getPriorityQueueRemoveTimeNanos() { return priorityQueueRemoveTimeNanos.get(); }

    public static long getTotalStateReads() { return totalStateReads.get(); }
    public static long getTotalStateWrites() { return totalStateWrites.get(); }
    public static long getTotalStateDeletes() { return totalStateDeletes.get(); }
    public static long getTotalStateOperations() { return totalStateOperations.get(); }
    public static long getTotalTimeNanos() { return totalTimeNanos.get(); }

    // ==================== Print/Summary Methods ====================

    /**
     * Prints a summary of all collected metrics to stdout (global + per-query, 方案B).
     */
    public static void printSummary() {
        printSummary(null);
    }

    /**
     * Prints metrics for a specific query, or all queries if queryName is null.
     *
     * @param queryName null prints all queries plus global; non-null prints only that query
     */
    public static void printSummary(String queryName) {
        long totalOps = totalStateOperations.get();
        long totalTime = totalTimeNanos.get();
        long duration = System.currentTimeMillis() - sessionStartTime;

        System.out.println("================================================================================");
        System.out.println("OmniStateStore State Operation Metrics");
        System.out.println("================================================================================");
        System.out.println("Duration: " + duration + " ms");
        System.out.println("Total Time: " + formatNanos(totalTime));

        if (queryName == null) {
            // Print global summary
            System.out.println("--------------------------------------------------------------------------------");
            System.out.println("[GLOBAL SUMMARY] Query: " + currentQuery);
            printGlobalSummary(totalOps, totalTime);

            // Print per-query summaries
            if (!queryMetricsMap.isEmpty()) {
                System.out.println("--------------------------------------------------------------------------------");
                System.out.println("[PER-QUERY SUMMARY]");
                queryMetricsMap.forEach((q, m) -> {
                    System.out.println("  --- Query: " + q + " ---");
                    printQuerySummary(q, m);
                });
            }
        } else {
            System.out.println("--------------------------------------------------------------------------------");
            System.out.println("[QUERY: " + queryName + "]");
            QueryMetrics m = queryMetricsMap.get(queryName);
            if (m != null) {
                printQuerySummary(queryName, m);
            } else {
                System.out.println("  (no metrics for query: " + queryName + ")");
            }
        }

        System.out.println("================================================================================");
    }

    private static void printGlobalSummary(long totalOps, long totalTime) {
        long lsAddTime = listStateAddTimeNanos.get();
        long lsClearTime = listStateClearTimeNanos.get();
        System.out.println("TOTAL OPERATIONS: " + totalOps);
        System.out.println("  - Reads:  " + totalStateReads.get() + " (" + getPercentage(totalStateReads.get(), totalOps)
                + "%, " + getTimePercentage(valueStateReadTimeNanos.get() + mapStateReadTimeNanos.get() + listStateReadTimeNanos.get() + priorityQueuePollTimeNanos.get(), totalTime) + "% time)");
        System.out.println("  - Writes: " + totalStateWrites.get() + " (" + getPercentage(totalStateWrites.get(), totalOps)
                + "%, " + getTimePercentage(valueStateWriteTimeNanos.get() + mapStateWriteTimeNanos.get() + listStateWriteTimeNanos.get() + priorityQueueAddTimeNanos.get() + lsAddTime, totalTime) + "% time)");
        System.out.println("  - Deletes: " + totalStateDeletes.get() + " (" + getPercentage(totalStateDeletes.get(), totalOps) + "%)");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("VALUE_STATE:");
        System.out.println("  - Reads:  count=" + valueStateReads.get() + " (" + getPercentage(valueStateReads.get(), totalOps) + "%), time=" + formatNanos(valueStateReadTimeNanos.get()) + " (" + getTimePercentage(valueStateReadTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(valueStateReadTimeNanos.get(), valueStateReads.get()));
        System.out.println("  - Writes: count=" + valueStateWrites.get() + " (" + getPercentage(valueStateWrites.get(), totalOps) + "%), time=" + formatNanos(valueStateWriteTimeNanos.get()) + " (" + getTimePercentage(valueStateWriteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(valueStateWriteTimeNanos.get(), valueStateWrites.get()));
        System.out.println("  - Deletes: count=" + valueStateDeletes.get() + " (" + getPercentage(valueStateDeletes.get(), totalOps) + "%), time=" + formatNanos(valueStateDeleteTimeNanos.get()) + " (" + getTimePercentage(valueStateDeleteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(valueStateDeleteTimeNanos.get(), valueStateDeletes.get()));
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("MAP_STATE:");
        System.out.println("  - Reads:       count=" + mapStateReads.get() + " (" + getPercentage(mapStateReads.get(), totalOps) + "%), time=" + formatNanos(mapStateReadTimeNanos.get()) + " (" + getTimePercentage(mapStateReadTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(mapStateReadTimeNanos.get(), mapStateReads.get()));
        System.out.println("  - Writes:      count=" + mapStateWrites.get() + " (" + getPercentage(mapStateWrites.get(), totalOps) + "%), time=" + formatNanos(mapStateWriteTimeNanos.get()) + " (" + getTimePercentage(mapStateWriteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(mapStateWriteTimeNanos.get(), mapStateWrites.get()));
        System.out.println("  - Deletes:     count=" + mapStateDeletes.get() + " (" + getPercentage(mapStateDeletes.get(), totalOps) + "%), time=" + formatNanos(mapStateDeleteTimeNanos.get()) + " (" + getTimePercentage(mapStateDeleteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(mapStateDeleteTimeNanos.get(), mapStateDeletes.get()));
        System.out.println("  - RangeQueries: count=" + mapStateRangeQueries.get() + " (" + getPercentage(mapStateRangeQueries.get(), totalOps) + "%), time=" + formatNanos(mapStateRangeQueryTimeNanos.get()) + " (" + getTimePercentage(mapStateRangeQueryTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(mapStateRangeQueryTimeNanos.get(), mapStateRangeQueries.get()));
        System.out.println("  - Merges:      count=" + mapStateMerges.get() + " (" + getPercentage(mapStateMerges.get(), totalOps) + "%), time=" + formatNanos(mapStateMergeTimeNanos.get()) + " (" + getTimePercentage(mapStateMergeTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(mapStateMergeTimeNanos.get(), mapStateMerges.get()));
        System.out.println("  - Iterators:   count=" + mapStateIterators.get() + " (" + getPercentage(mapStateIterators.get(), totalOps) + "%)");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("LIST_STATE:");
        System.out.println("  - Reads:   count=" + listStateReads.get() + " (" + getPercentage(listStateReads.get(), totalOps) + "%), time=" + formatNanos(listStateReadTimeNanos.get()) + " (" + getTimePercentage(listStateReadTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(listStateReadTimeNanos.get(), listStateReads.get()));
        System.out.println("  - Writes:  count=" + listStateWrites.get() + " (" + getPercentage(listStateWrites.get(), totalOps) + "%), time=" + formatNanos(listStateWriteTimeNanos.get()) + " (" + getTimePercentage(listStateWriteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(listStateWriteTimeNanos.get(), listStateWrites.get()));
        System.out.println("  - Adds:    count=" + listStateAdds.get() + " (" + getPercentage(listStateAdds.get(), totalOps) + "%), time=" + formatNanos(lsAddTime) + " (" + getTimePercentage(lsAddTime, totalTime) + "%), avg=" + avgPerOp(lsAddTime, listStateAdds.get()));
        System.out.println("  - Deletes: count=" + listStateDeletes.get() + " (" + getPercentage(listStateDeletes.get(), totalOps) + "%), time=" + formatNanos(listStateDeleteTimeNanos.get()) + " (" + getTimePercentage(listStateDeleteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(listStateDeleteTimeNanos.get(), listStateDeletes.get()));
        System.out.println("  - Clears:  count=" + listStateClears.get() + " (" + getPercentage(listStateClears.get(), totalOps) + "%), time=" + formatNanos(lsClearTime) + " (" + getTimePercentage(lsClearTime, totalTime) + "%), avg=" + avgPerOp(lsClearTime, listStateClears.get()));
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("PRIORITY_QUEUE:");
        System.out.println("  - Polls:   count=" + priorityQueuePolls.get() + " (" + getPercentage(priorityQueuePolls.get(), totalOps) + "%), time=" + formatNanos(priorityQueuePollTimeNanos.get()) + " (" + getTimePercentage(priorityQueuePollTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueuePollTimeNanos.get(), priorityQueuePolls.get()));
        System.out.println("  - Adds:    count=" + priorityQueueAdds.get() + " (" + getPercentage(priorityQueueAdds.get(), totalOps) + "%), time=" + formatNanos(priorityQueueAddTimeNanos.get()) + " (" + getTimePercentage(priorityQueueAddTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueueAddTimeNanos.get(), priorityQueueAdds.get()));
        System.out.println("  - Removes: count=" + priorityQueueRemoves.get() + " (" + getPercentage(priorityQueueRemoves.get(), totalOps) + "%), time=" + formatNanos(priorityQueueRemoveTimeNanos.get()) + " (" + getTimePercentage(priorityQueueRemoveTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueueRemoveTimeNanos.get(), priorityQueueRemoves.get()));
    }

    private static void printQuerySummary(String queryName, QueryMetrics m) {
        long totalOps = m.totalOps.get();
        long totalTime = m.totalTimeNanos.get();
        System.out.println("  totalOps=" + totalOps + " totalTime=" + formatNanos(totalTime));
        System.out.println("  [ValueState] reads=" + m.vsReads.get() + " writes=" + m.vsWrites.get() + " deletes=" + m.vsDeletes.get());
        System.out.println("  [MapState] reads=" + m.msReads.get() + " writes=" + m.msWrites.get() + " deletes=" + m.msDeletes.get()
                + " rangeQueries=" + m.msRangeQueries.get() + " merges=" + m.msMerges.get() + " iterators=" + m.msIterators.get());
        System.out.println("  [ListState] reads=" + m.lsReads.get() + " writes=" + m.lsWrites.get()
                + " adds=" + m.lsAdds.get() + " deletes=" + m.lsDeletes.get() + " clears=" + m.lsClears.get());
        System.out.println("  [PriorityQueue] polls=" + m.pqPolls.get() + " adds=" + m.pqAdds.get() + " removes=" + m.pqRemoves.get());
    }

    /**
     * Exports metrics to a CSV file (方案B: exports all query buckets).
     *
     * @param append Whether to append to existing file (true) or overwrite (false)
     */
    public static void exportToCsv(boolean append) {
        String csvFile = "/tmp/omnistate_metrics.csv";
        String header = "timestamp,query,total_ops,total_time_ms,"
                + "vs_reads,vs_read_time_ms,vs_writes,vs_write_time_ms,vs_deletes,vs_delete_time_ms,"
                + "ms_reads,ms_read_time_ms,ms_writes,ms_write_time_ms,ms_deletes,ms_delete_time_ms,"
                + "ms_range_queries,ms_range_query_time_ms,ms_merges,ms_merge_time_ms,ms_iterators,"
                + "ls_reads,ls_read_time_ms,ls_writes,ls_write_time_ms,ls_adds,ls_add_time_ms,"
                + "ls_deletes,ls_delete_time_ms,ls_clears,ls_clear_time_ms,"
                + "pq_polls,pq_poll_time_ms,pq_adds,pq_add_time_ms,pq_removes,pq_remove_time_ms";

        try (PrintWriter writer = new PrintWriter(new FileWriter(csvFile, append))) {
            if (!append) {
                writer.println(header);
            }
            String timestamp = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());

            // Export global row
            writer.println(String.format("%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d",
                    timestamp,
                    currentQuery,
                    totalStateOperations.get(),
                    totalTimeNanos.get() / 1_000_000,
                    valueStateReads.get(),
                    valueStateReadTimeNanos.get() / 1_000_000,
                    valueStateWrites.get(),
                    valueStateWriteTimeNanos.get() / 1_000_000,
                    valueStateDeletes.get(),
                    valueStateDeleteTimeNanos.get() / 1_000_000,
                    mapStateReads.get(),
                    mapStateReadTimeNanos.get() / 1_000_000,
                    mapStateWrites.get(),
                    mapStateWriteTimeNanos.get() / 1_000_000,
                    mapStateDeletes.get(),
                    mapStateDeleteTimeNanos.get() / 1_000_000,
                    mapStateRangeQueries.get(),
                    mapStateRangeQueryTimeNanos.get() / 1_000_000,
                    mapStateMerges.get(),
                    mapStateMergeTimeNanos.get() / 1_000_000,
                    mapStateIterators.get(),
                    listStateReads.get(),
                    listStateReadTimeNanos.get() / 1_000_000,
                    listStateWrites.get(),
                    listStateWriteTimeNanos.get() / 1_000_000,
                    listStateAdds.get(),
                    listStateAddTimeNanos.get() / 1_000_000,
                    listStateDeletes.get(),
                    listStateDeleteTimeNanos.get() / 1_000_000,
                    listStateClears.get(),
                    listStateClearTimeNanos.get() / 1_000_000,
                    priorityQueuePolls.get(),
                    priorityQueuePollTimeNanos.get() / 1_000_000,
                    priorityQueueAdds.get(),
                    priorityQueueAddTimeNanos.get() / 1_000_000,
                    priorityQueueRemoves.get(),
                    priorityQueueRemoveTimeNanos.get() / 1_000_000
            ));

            // Export per-query rows
            queryMetricsMap.forEach((qName, m) -> {
                writer.println(String.format("%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d",
                        timestamp,
                        qName,
                        m.totalOps.get(),
                        m.totalTimeNanos.get() / 1_000_000,
                        m.vsReads.get(),
                        m.vsReadTimeNanos.get() / 1_000_000,
                        m.vsWrites.get(),
                        m.vsWriteTimeNanos.get() / 1_000_000,
                        m.vsDeletes.get(),
                        m.vsDeleteTimeNanos.get() / 1_000_000,
                        m.msReads.get(),
                        m.msReadTimeNanos.get() / 1_000_000,
                        m.msWrites.get(),
                        m.msWriteTimeNanos.get() / 1_000_000,
                        m.msDeletes.get(),
                        m.msDeleteTimeNanos.get() / 1_000_000,
                        m.msRangeQueries.get(),
                        m.msRangeQueryTimeNanos.get() / 1_000_000,
                        m.msMerges.get(),
                        m.msMergeTimeNanos.get() / 1_000_000,
                        m.msIterators.get(),
                        m.lsReads.get(),
                        m.lsReadTimeNanos.get() / 1_000_000,
                        m.lsWrites.get(),
                        m.lsWriteTimeNanos.get() / 1_000_000,
                        m.lsAdds.get(),
                        m.lsAddTimeNanos.get() / 1_000_000,
                        m.lsDeletes.get(),
                        m.lsDeleteTimeNanos.get() / 1_000_000,
                        m.lsClears.get(),
                        m.lsClearTimeNanos.get() / 1_000_000,
                        m.pqPolls.get(),
                        m.pqPollTimeNanos.get() / 1_000_000,
                        m.pqAdds.get(),
                        m.pqAddTimeNanos.get() / 1_000_000,
                        m.pqRemoves.get(),
                        m.pqRemoveTimeNanos.get() / 1_000_000
                ));
            });

            System.out.println("[Metrics] Exported to " + csvFile);
        } catch (IOException e) {
            System.err.println("[Metrics] Failed to export CSV: " + e.getMessage());
        }
    }

    /**
     * Gets the instance for Flink metrics integration.
     *
     * @return The singleton instance
     */
    public static StateOperationMetrics getInstance() {
        return Holder.INSTANCE;
    }

    private static class Holder {
        private static final StateOperationMetrics INSTANCE = new StateOperationMetrics();
    }

    // ==================== Periodic Logging (TM logs via SLF4J) ====================

    private static final org.slf4j.Logger LOG =
            org.slf4j.LoggerFactory.getLogger(StateOperationMetrics.class);

    /** Daemon thread that periodically dumps a snapshot to TM logs. */
    private static final Thread PERIODIC_LOGGER;

    /** Interval between log emissions, in milliseconds. */
    private static final long LOG_INTERVAL_MS = 30_000L;

    static {
        PERIODIC_LOGGER = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(LOG_INTERVAL_MS);
                    long total = totalStateOperations.get();
                    if (total > 0) {
                        long totalTimeMs = totalTimeNanos.get() / 1_000_000;
                        long vsReadTimeMs = valueStateReadTimeNanos.get() / 1_000_000;
                        long vsWriteTimeMs = valueStateWriteTimeNanos.get() / 1_000_000;
                        long vsDeleteTimeMs = valueStateDeleteTimeNanos.get() / 1_000_000;
                        long msReadTimeMs = mapStateReadTimeNanos.get() / 1_000_000;
                        long msWriteTimeMs = mapStateWriteTimeNanos.get() / 1_000_000;
                        long msDeleteTimeMs = mapStateDeleteTimeNanos.get() / 1_000_000;
                        long msRangeQTimeMs = mapStateRangeQueryTimeNanos.get() / 1_000_000;
                        long msMergeTimeMs = mapStateMergeTimeNanos.get() / 1_000_000;
                        long lsReadTimeMs = listStateReadTimeNanos.get() / 1_000_000;
                        long lsWriteTimeMs = listStateWriteTimeNanos.get() / 1_000_000;
                        long lsAddTimeMs = listStateAddTimeNanos.get() / 1_000_000;
                        long lsDeleteTimeMs = listStateDeleteTimeNanos.get() / 1_000_000;
                        long lsClearTimeMs = listStateClearTimeNanos.get() / 1_000_000;
                        long pqPollTimeMs = priorityQueuePollTimeNanos.get() / 1_000_000;
                        long pqAddTimeMs = priorityQueueAddTimeNanos.get() / 1_000_000;
                        long pqRemoveTimeMs = priorityQueueRemoveTimeNanos.get() / 1_000_000;
                        LOG.info("[StateOpMetrics global] "
                                + "query={} totalOps={} totalTimeMs={} "
                                + "vsRead={} vsReadTimeMs={} vsWrite={} vsWriteTimeMs={} vsDelete={} vsDeleteTimeMs={} "
                                + "msRead={} msReadTimeMs={} msWrite={} msWriteTimeMs={} msDelete={} msDeleteTimeMs={} "
                                + "msRangeQ={} msRangeQTimeMs={} msMerge={} msMergeTimeMs={} "
                                + "lsRead={} lsReadTimeMs={} lsWrite={} lsWriteTimeMs={} lsAdd={} lsAddTimeMs={} lsDelete={} lsDeleteTimeMs={} lsClear={} lsClearTimeMs={} "
                                + "pqPoll={} pqPollTimeMs={} pqAdd={} pqAddTimeMs={} pqRemove={} pqRemoveTimeMs={}",
                                currentQuery, total, totalTimeMs,
                                valueStateReads.get(), vsReadTimeMs,
                                valueStateWrites.get(), vsWriteTimeMs,
                                valueStateDeletes.get(), vsDeleteTimeMs,
                                mapStateReads.get(), msReadTimeMs,
                                mapStateWrites.get(), msWriteTimeMs,
                                mapStateDeletes.get(), msDeleteTimeMs,
                                mapStateRangeQueries.get(), msRangeQTimeMs,
                                mapStateMerges.get(), msMergeTimeMs,
                                listStateReads.get(), lsReadTimeMs,
                                listStateWrites.get(), lsWriteTimeMs,
                                listStateAdds.get(), lsAddTimeMs,
                                listStateDeletes.get(), lsDeleteTimeMs,
                                listStateClears.get(), lsClearTimeMs,
                                priorityQueuePolls.get(), pqPollTimeMs,
                                priorityQueueAdds.get(), pqAddTimeMs,
                                priorityQueueRemoves.get(), pqRemoveTimeMs);
                        // Per-query snapshot (方案B)
                        queryMetricsMap.forEach((qName, m) -> {
                            LOG.info("[StateOpMetrics query={}] "
                                    + "totalOps={} totalTimeMs={} "
                                    + "vsRead={} vsWrite={} vsDelete={} "
                                    + "msRead={} msWrite={} msDelete={} msRangeQ={} msMerge={} msIterators={} "
                                    + "lsRead={} lsWrite={} lsAdd={} lsDelete={} lsClear={} "
                                    + "pqPoll={} pqAdd={} pqRemove={}",
                                    qName, m.totalOps.get(), m.totalTimeNanos.get() / 1_000_000,
                                    m.vsReads.get(), m.vsWrites.get(), m.vsDeletes.get(),
                                    m.msReads.get(), m.msWrites.get(), m.msDeletes.get(),
                                    m.msRangeQueries.get(), m.msMerges.get(), m.msIterators.get(),
                                    m.lsReads.get(), m.lsWrites.get(), m.lsAdds.get(),
                                    m.lsDeletes.get(), m.lsClears.get(),
                                    m.pqPolls.get(), m.pqAdds.get(), m.pqRemoves.get());
                        });
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "StateOpMetrics-logger");
        PERIODIC_LOGGER.setDaemon(true);
        PERIODIC_LOGGER.setContextClassLoader(null);
        PERIODIC_LOGGER.start();
    }

    // ==================== Utility Methods ====================

    private static String getPercentage(long value, long total) {
        if (total == 0) return "0.00";
        return String.format("%.2f", (value * 100.0) / total);
    }

    private static String formatNanos(long nanos) {
        if (nanos < 1000) {
            return nanos + " ns";
        } else if (nanos < 1_000_000) {
            return String.format("%.2f us", nanos / 1000.0);
        } else if (nanos < 1_000_000_000) {
            return String.format("%.2f ms", nanos / 1_000_000.0);
        } else {
            return String.format("%.2f s", nanos / 1_000_000_000.0);
        }
    }

    private static String getTimePercentage(long nanos, long totalNanos) {
        if (totalNanos == 0) return "0.00";
        return String.format("%.2f", (nanos * 100.0) / totalNanos);
    }

    private static String avgPerOp(long timeNanos, long count) {
        if (count <= 0) return "N/A";
        return formatNanos(timeNanos / Math.max(1, count)) + "/op";
    }
}
