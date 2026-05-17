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
    }

    /**
     * Records a MapState iterator creation.
     *
     * @param timeNanos The time taken for the operation in nanoseconds
     */
    public static void recordMapStateIterator(long timeNanos) {
        mapStateIterators.incrementAndGet();
        totalStateOperations.incrementAndGet();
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

    // ==================== Print/Summary Methods ====================

    /**
     * Prints a summary of all collected metrics to stdout.
     */
    public static void printSummary() {
        long totalOps = totalStateOperations.get();
        long duration = System.currentTimeMillis() - sessionStartTime;

        System.out.println("================================================================================");
        System.out.println("OmniStateStore State Operation Metrics");
        System.out.println("================================================================================");
        System.out.println("Query: " + currentQuery);
        System.out.println("Duration: " + duration + " ms");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("TOTAL OPERATIONS: " + totalOps);
        System.out.println("  - Reads:  " + totalStateReads.get() + " (" + getPercentage(totalStateReads.get(), totalOps) + "%)");
        System.out.println("  - Writes: " + totalStateWrites.get() + " (" + getPercentage(totalStateWrites.get(), totalOps) + "%)");
        System.out.println("  - Deletes: " + totalStateDeletes.get() + " (" + getPercentage(totalStateDeletes.get(), totalOps) + "%)");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("VALUE_STATE:");
        System.out.println("  - Reads:  " + valueStateReads.get() + " (" + getPercentage(valueStateReads.get(), totalOps) + "%, " + formatNanos(valueStateReadTimeNanos.get()) + ")");
        System.out.println("  - Writes: " + valueStateWrites.get() + " (" + getPercentage(valueStateWrites.get(), totalOps) + "%, " + formatNanos(valueStateWriteTimeNanos.get()) + ")");
        System.out.println("  - Deletes: " + valueStateDeletes.get() + " (" + getPercentage(valueStateDeletes.get(), totalOps) + "%)");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("MAP_STATE:");
        System.out.println("  - Reads:       " + mapStateReads.get() + " (" + getPercentage(mapStateReads.get(), totalOps) + "%, " + formatNanos(mapStateReadTimeNanos.get()) + ")");
        System.out.println("  - Writes:      " + mapStateWrites.get() + " (" + getPercentage(mapStateWrites.get(), totalOps) + "%, " + formatNanos(mapStateWriteTimeNanos.get()) + ")");
        System.out.println("  - Deletes:     " + mapStateDeletes.get() + " (" + getPercentage(mapStateDeletes.get(), totalOps) + "%)");
        System.out.println("  - RangeQueries:" + mapStateRangeQueries.get() + " (" + getPercentage(mapStateRangeQueries.get(), totalOps) + "%, " + formatNanos(mapStateRangeQueryTimeNanos.get()) + ")");
        System.out.println("  - Merges:      " + mapStateMerges.get() + " (" + getPercentage(mapStateMerges.get(), totalOps) + "%, " + formatNanos(mapStateMergeTimeNanos.get()) + ")");
        System.out.println("  - Iterators:  " + mapStateIterators.get());
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("LIST_STATE:");
        System.out.println("  - Reads:   " + listStateReads.get() + " (" + getPercentage(listStateReads.get(), totalOps) + "%)");
        System.out.println("  - Writes:  " + listStateWrites.get() + " (" + getPercentage(listStateWrites.get(), totalOps) + "%)");
        System.out.println("  - Adds:    " + listStateAdds.get() + " (" + getPercentage(listStateAdds.get(), totalOps) + "%)");
        System.out.println("  - Deletes: " + listStateDeletes.get() + " (" + getPercentage(listStateDeletes.get(), totalOps) + "%)");
        System.out.println("--------------------------------------------------------------------------------");
        System.out.println("PRIORITY_QUEUE:");
        System.out.println("  - Polls:   " + priorityQueuePolls.get() + " (" + getPercentage(priorityQueuePolls.get(), totalOps) + "%)");
        System.out.println("  - Adds:    " + priorityQueueAdds.get() + " (" + getPercentage(priorityQueueAdds.get(), totalOps) + "%)");
        System.out.println("  - Removes: " + priorityQueueRemoves.get() + " (" + getPercentage(priorityQueueRemoves.get(), totalOps) + "%)");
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
                writer.println("timestamp,query,total_ops,vs_reads,vs_writes,vs_deletes," +
                        "ms_reads,ms_writes,ms_deletes,ms_range_queries,ms_merges," +
                        "ls_reads,ls_writes,ls_adds,ls_deletes," +
                        "pq_polls,pq_adds,pq_removes");
            }

            writer.println(String.format("%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d",
                    timestamp,
                    currentQuery,
                    totalStateOperations.get(),
                    valueStateReads.get(),
                    valueStateWrites.get(),
                    valueStateDeletes.get(),
                    mapStateReads.get(),
                    mapStateWrites.get(),
                    mapStateDeletes.get(),
                    mapStateRangeQueries.get(),
                    mapStateMerges.get(),
                    listStateReads.get(),
                    listStateWrites.get(),
                    listStateAdds.get(),
                    listStateDeletes.get(),
                    priorityQueuePolls.get(),
                    priorityQueueAdds.get(),
                    priorityQueueRemoves.get()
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
                        LOG.info("[StateOpMetrics snapshot] "
                                + "totalOps={} reads={} writes={} deletes={} "
                                + "vsRead={} vsWrite={} vsDelete={} "
                                + "msRead={} msWrite={} msDelete={} msRangeQ={} msMerge={} "
                                + "lsRead={} lsWrite={} "
                                + "pqPoll={} pqAdd={}",
                                total,
                                totalStateReads.get(), totalStateWrites.get(), totalStateDeletes.get(),
                                valueStateReads.get(), valueStateWrites.get(), valueStateDeletes.get(),
                                mapStateReads.get(), mapStateWrites.get(), mapStateDeletes.get(),
                                mapStateRangeQueries.get(), mapStateMerges.get(),
                                listStateReads.get(), listStateWrites.get(),
                                priorityQueuePolls.get(), priorityQueueAdds.get());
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
}
