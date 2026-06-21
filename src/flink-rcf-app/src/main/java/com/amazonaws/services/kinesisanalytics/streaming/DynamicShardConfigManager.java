/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class DynamicShardConfigManager {

    private static final Logger LOG = LoggerFactory.getLogger(DynamicShardConfigManager.class);

    static final int MIN_SHARD_GETRECORDS_MAX = 1000;
    static final int MAX_SHARD_GETRECORDS_MAX = 10000;
    static final long MIN_SHARD_GETRECORDS_INTERVAL_MILLIS = 50L;
    static final long MAX_SHARD_GETRECORDS_INTERVAL_MILLIS = 2000L;

    private static final double BACKPRESSURE_HIGH_THRESHOLD = 0.8;
    private static final double BACKPRESSURE_LOW_THRESHOLD = 0.3;
    private static final long LATENCY_SLA_MILLIS = 5000L;
    private static final double ADJUSTMENT_FACTOR = 0.5;

    private final Map<String, StreamShardState> streamStates;
    private final ScheduledExecutorService scheduler;
    private final long adjustmentIntervalMillis;
    private volatile boolean running;

    public DynamicShardConfigManager(List<StreamConfig> streamConfigs, long adjustmentIntervalMillis) {
        this.streamStates = new ConcurrentHashMap<>();
        this.adjustmentIntervalMillis = adjustmentIntervalMillis;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "DynamicShardConfigManager");
            t.setDaemon(true);
            return t;
        });
        this.running = false;

        for (StreamConfig config : streamConfigs) {
            streamStates.put(config.getStreamName(), new StreamShardState(config));
        }
    }

    public void start() {
        if (running) {
            return;
        }
        running = true;
        scheduler.scheduleAtFixedRate(
                this::adjustAllStreams,
                adjustmentIntervalMillis,
                adjustmentIntervalMillis,
                TimeUnit.MILLISECONDS
        );
        LOG.info("DynamicShardConfigManager started with adjustment interval {}ms", adjustmentIntervalMillis);
    }

    public void stop() {
        running = false;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public void recordMetrics(String streamName, double backpressureRatio, long e2eLatencyMillis, long recordsProcessed) {
        StreamShardState state = streamStates.get(streamName);
        if (state != null) {
            state.backpressureRatio = backpressureRatio;
            state.e2eLatencyMillis.set(e2eLatencyMillis);
            state.recordsProcessed.addAndGet(recordsProcessed);
        }
    }

    public int getCurrentShardGetRecordsMax(String streamName) {
        StreamShardState state = streamStates.get(streamName);
        return state != null ? state.currentShardGetRecordsMax : MAX_SHARD_GETRECORDS_MAX;
    }

    public long getCurrentShardGetRecordsIntervalMillis(String streamName) {
        StreamShardState state = streamStates.get(streamName);
        return state != null ? state.currentShardGetRecordsIntervalMillis : MAX_SHARD_GETRECORDS_INTERVAL_MILLIS;
    }

    private void adjustAllStreams() {
        for (Map.Entry<String, StreamShardState> entry : streamStates.entrySet()) {
            try {
                adjustStream(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                LOG.error("Error adjusting shard config for stream '{}': {}", entry.getKey(), e.getMessage(), e);
            }
        }
    }

    private void adjustStream(String streamName, StreamShardState state) {
        double bp = state.backpressureRatio;
        long latency = state.e2eLatencyMillis.get();

        int currentMax = state.currentShardGetRecordsMax;
        long currentInterval = state.currentShardGetRecordsIntervalMillis;

        int newMax = currentMax;
        long newInterval = currentInterval;

        if (bp > BACKPRESSURE_HIGH_THRESHOLD || latency > LATENCY_SLA_MILLIS) {
            newMax = (int) Math.max(MIN_SHARD_GETRECORDS_MAX,
                    currentMax * (1.0 - ADJUSTMENT_FACTOR));
            newInterval = (long) Math.min(MAX_SHARD_GETRECORDS_INTERVAL_MILLIS,
                    currentInterval * (1.0 + ADJUSTMENT_FACTOR));

            LOG.info("Backpressure detected on stream '{}': bp={}, latency={}ms. " +
                     "Reducing throughput: shardMax {}->{} interval {}->{}ms",
                     streamName, String.format("%.2f", bp), latency,
                     currentMax, newMax, currentInterval, newInterval);
        } else if (bp < BACKPRESSURE_LOW_THRESHOLD && latency < LATENCY_SLA_MILLIS / 2) {
            newMax = (int) Math.min(MAX_SHARD_GETRECORDS_MAX,
                    currentMax * (1.0 + ADJUSTMENT_FACTOR * 0.5));
            newInterval = (long) Math.max(MIN_SHARD_GETRECORDS_INTERVAL_MILLIS,
                    currentInterval * (1.0 - ADJUSTMENT_FACTOR * 0.3));

            LOG.info("Low pressure on stream '{}': bp={}, latency={}ms. " +
                     "Increasing throughput: shardMax {}->{} interval {}->{}ms",
                     streamName, String.format("%.2f", bp), latency,
                     currentMax, newMax, currentInterval, newInterval);
        }

        state.currentShardGetRecordsMax = newMax;
        state.currentShardGetRecordsIntervalMillis = newInterval;
    }

    public Map<String, ShardConfigSnapshot> getSnapshots() {
        Map<String, ShardConfigSnapshot> snapshots = new java.util.HashMap<>();
        for (Map.Entry<String, StreamShardState> entry : streamStates.entrySet()) {
            StreamShardState s = entry.getValue();
            snapshots.put(entry.getKey(), new ShardConfigSnapshot(
                    entry.getKey(),
                    s.currentShardGetRecordsMax,
                    s.currentShardGetRecordsIntervalMillis,
                    s.backpressureRatio,
                    s.e2eLatencyMillis.get()
            ));
        }
        return snapshots;
    }

    private static class StreamShardState {
        final StreamConfig config;
        volatile int currentShardGetRecordsMax;
        volatile long currentShardGetRecordsIntervalMillis;
        volatile double backpressureRatio;
        final AtomicLong e2eLatencyMillis;
        final AtomicLong recordsProcessed;

        StreamShardState(StreamConfig config) {
            this.config = config;
            this.currentShardGetRecordsMax = config.getShardGetRecordsMax();
            this.currentShardGetRecordsIntervalMillis = config.getShardGetRecordsIntervalMillis();
            this.backpressureRatio = 0.0;
            this.e2eLatencyMillis = new AtomicLong(0);
            this.recordsProcessed = new AtomicLong(0);
        }
    }

    public static class ShardConfigSnapshot {
        private final String streamName;
        private final int shardGetRecordsMax;
        private final long shardGetRecordsIntervalMillis;
        private final double backpressureRatio;
        private final long e2eLatencyMillis;

        public ShardConfigSnapshot(String streamName, int shardGetRecordsMax,
                                    long shardGetRecordsIntervalMillis,
                                    double backpressureRatio, long e2eLatencyMillis) {
            this.streamName = streamName;
            this.shardGetRecordsMax = shardGetRecordsMax;
            this.shardGetRecordsIntervalMillis = shardGetRecordsIntervalMillis;
            this.backpressureRatio = backpressureRatio;
            this.e2eLatencyMillis = e2eLatencyMillis;
        }

        @Override
        public String toString() {
            return "ShardConfig{stream='" + streamName + "', max=" + shardGetRecordsMax +
                   ", interval=" + shardGetRecordsIntervalMillis + "ms, bp=" +
                   String.format("%.2f", backpressureRatio) + ", latency=" + e2eLatencyMillis + "ms}";
        }
    }
}
