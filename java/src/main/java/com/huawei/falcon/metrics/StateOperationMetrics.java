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

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.text.SimpleDateFormat;
import java.util.Date;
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
    }

    /**
     * Records a ListState add operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordListStateAdd(long timeNanos) {
        listStateAdds.incrementAndGet();
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a ListState clear operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordListStateClear(long timeNanos) {
        listStateClears.incrementAndGet();
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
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
    }

    /**
     * Records a PriorityQueue add (write) operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordPriorityQueueAdd(long timeNanos) {
        priorityQueueAdds.incrementAndGet();
        priorityQueueAddTimeNanos.addAndGet(timeNanos);
        totalStateWrites.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
    }

    /**
     * Records a PriorityQueue remove (delete) operation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordPriorityQueueRemove(long timeNanos) {
        priorityQueueRemoves.incrementAndGet();
        priorityQueueRemoveTimeNanos.addAndGet(timeNanos);
        totalStateDeletes.incrementAndGet();
        totalStateOperations.incrementAndGet();
        totalTimeNanos.addAndGet(timeNanos);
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
        listStateDeletes.set(0);
        listStateAdds.set(0);
        listStateClears.set(0);
        listStateReadTimeNanos.set(0);
        listStateWriteTimeNanos.set(0);
        listStateDeleteTimeNanos.set(0);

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
    public static long getListStateDeletes() { return listStateDeletes.get(); }
    public static long getListStateAdds() { return listStateAdds.get(); }

    public static long getPriorityQueuePolls() { return priorityQueuePolls.get(); }
    public static long getPriorityQueueAdds() { return priorityQueueAdds.get(); }
    public static long getPriorityQueueRemoves() { return priorityQueueRemoves.get(); }

    public static long getTotalStateReads() { return totalStateReads.get(); }
    public static long getTotalStateWrites() { return totalStateWrites.get(); }
    public static long getTotalStateDeletes() { return totalStateDeletes.get(); }
    public static long getTotalStateOperations() { return totalStateOperations.get(); }
    public static long getTotalTimeNanos() { return totalTimeNanos.get(); }

    // ==================== Print/Summary Methods ====================

    /**
     * Prints a summary of all collected metrics to stdout.
     */
    public static void printSummary() {
        long totalOps = totalStateOperations.get();
        long totalTime = totalTimeNanos.get();
        long duration = System.currentTimeMillis() - sessionStartTime;

        System.out.println("================================================================================");
        System.out.println("OmniStateStore State Operation Metrics");
        System.out.println("================================================================================");
        System.out.println("Query: " + currentQuery);
        System.out.println("Duration: " + duration + " ms");
        System.out.println("Total Time: " + formatNanos(totalTime));
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("TOTAL OPERATIONS: " + totalOps);
        System.out.println("  - Reads:  " + totalStateReads.get() + " (" + getPercentage(totalStateReads.get(), totalOps) + "%, " + getTimePercentage(valueStateReadTimeNanos.get() + mapStateReadTimeNanos.get() + listStateReadTimeNanos.get() + priorityQueuePollTimeNanos.get(), totalTime) + "% time)");
        System.out.println("  - Writes: " + totalStateWrites.get() + " (" + getPercentage(totalStateWrites.get(), totalOps) + "%, " + getTimePercentage(valueStateWriteTimeNanos.get() + mapStateWriteTimeNanos.get() + listStateWriteTimeNanos.get() + priorityQueueAddTimeNanos.get(), totalTime) + "% time)");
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
        System.out.println("  - Adds:    count=" + listStateAdds.get() + " (" + getPercentage(listStateAdds.get(), totalOps) + "%)");
        System.out.println("  - Deletes: count=" + listStateDeletes.get() + " (" + getPercentage(listStateDeletes.get(), totalOps) + "%), time=" + formatNanos(listStateDeleteTimeNanos.get()) + " (" + getTimePercentage(listStateDeleteTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(listStateDeleteTimeNanos.get(), listStateDeletes.get()));
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("PRIORITY_QUEUE:");
        System.out.println("  - Polls:   count=" + priorityQueuePolls.get() + " (" + getPercentage(priorityQueuePolls.get(), totalOps) + "%), time=" + formatNanos(priorityQueuePollTimeNanos.get()) + " (" + getTimePercentage(priorityQueuePollTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueuePollTimeNanos.get(), priorityQueuePolls.get()));
        System.out.println("  - Adds:    count=" + priorityQueueAdds.get() + " (" + getPercentage(priorityQueueAdds.get(), totalOps) + "%), time=" + formatNanos(priorityQueueAddTimeNanos.get()) + " (" + getTimePercentage(priorityQueueAddTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueueAddTimeNanos.get(), priorityQueueAdds.get()));
        System.out.println("  - Removes: count=" + priorityQueueRemoves.get() + " (" + getPercentage(priorityQueueRemoves.get(), totalOps) + "%), time=" + formatNanos(priorityQueueRemoveTimeNanos.get()) + " (" + getTimePercentage(priorityQueueRemoveTimeNanos.get(), totalTime) + "%), avg=" + avgPerOp(priorityQueueRemoveTimeNanos.get(), priorityQueueRemoves.get()));
        System.out.println("================================================================================");
    }

    /**
     * Exports metrics to a CSV file.
     *
     * @param append Whether to append to existing file (true) or overwrite (false)
     */
    public static void exportToCsv(boolean append) {
        String timestamp = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date());
        String csvFile = "/tmp/omnistate_metrics.csv";

        try (PrintWriter writer = new PrintWriter(new FileWriter(csvFile, append))) {
            if (!append) {
                writer.println("timestamp,query,total_ops,total_time_ms," +
                        "vs_reads,vs_read_time_ms,vs_writes,vs_write_time_ms,vs_deletes,vs_delete_time_ms," +
                        "ms_reads,ms_read_time_ms,ms_writes,ms_write_time_ms,ms_deletes,ms_delete_time_ms," +
                        "ms_range_queries,ms_range_query_time_ms,ms_merges,ms_merge_time_ms,ms_iterators," +
                        "ls_reads,ls_read_time_ms,ls_writes,ls_write_time_ms,ls_adds,ls_deletes,ls_delete_time_ms," +
                        "pq_polls,pq_poll_time_ms,pq_adds,pq_add_time_ms,pq_removes,pq_remove_time_ms");
            }

            writer.println(String.format("%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d",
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
                    listStateDeletes.get(),
                    listStateDeleteTimeNanos.get() / 1_000_000,
                    priorityQueuePolls.get(),
                    priorityQueuePollTimeNanos.get() / 1_000_000,
                    priorityQueueAdds.get(),
                    priorityQueueAddTimeNanos.get() / 1_000_000,
                    priorityQueueRemoves.get(),
                    priorityQueueRemoveTimeNanos.get() / 1_000_000
            ));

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
                        long msReadTimeMs = mapStateReadTimeNanos.get() / 1_000_000;
                        long msWriteTimeMs = mapStateWriteTimeNanos.get() / 1_000_000;
                        long msRangeQTimeMs = mapStateRangeQueryTimeNanos.get() / 1_000_000;
                        long msMergeTimeMs = mapStateMergeTimeNanos.get() / 1_000_000;
                        long lsReadTimeMs = listStateReadTimeNanos.get() / 1_000_000;
                        long lsWriteTimeMs = listStateWriteTimeNanos.get() / 1_000_000;
                        long lsDeleteTimeMs = listStateDeleteTimeNanos.get() / 1_000_000;
                        long pqPollTimeMs = priorityQueuePollTimeNanos.get() / 1_000_000;
                        long pqAddTimeMs = priorityQueueAddTimeNanos.get() / 1_000_000;
                        long pqRemoveTimeMs = priorityQueueRemoveTimeNanos.get() / 1_000_000;
                        long vsDeleteTimeMs = valueStateDeleteTimeNanos.get() / 1_000_000;
                        long msDeleteTimeMs = mapStateDeleteTimeNanos.get() / 1_000_000;
                        LOG.info("[StateOpMetrics snapshot] "
                                + "totalOps={} totalTimeMs={} "
                                + "vsRead={} vsReadTimeMs={} vsWrite={} vsWriteTimeMs={} vsDelete={} vsDeleteTimeMs={} "
                                + "msRead={} msReadTimeMs={} msWrite={} msWriteTimeMs={} msDelete={} msDeleteTimeMs={} "
                                + "msRangeQ={} msRangeQTimeMs={} msMerge={} msMergeTimeMs={} "
                                + "lsRead={} lsReadTimeMs={} lsWrite={} lsWriteTimeMs={} lsDelete={} lsDeleteTimeMs={} "
                                + "pqPoll={} pqPollTimeMs={} pqAdd={} pqAddTimeMs={} pqRemove={} pqRemoveTimeMs={}",
                                total, totalTimeMs,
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
                                listStateDeletes.get(), lsDeleteTimeMs,
                                priorityQueuePolls.get(), pqPollTimeMs,
                                priorityQueueAdds.get(), pqAddTimeMs,
                                priorityQueueRemoves.get(), pqRemoveTimeMs);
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
