/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class RateLimitProcessFunction extends ProcessFunction<TaggedElement, TaggedElement> {

    private static final Logger LOG = LoggerFactory.getLogger(RateLimitProcessFunction.class);

    private static final int TOKEN_COST = 1;
    private static final long RETRY_DELAY_MS = 10L;

    private final PriorityRateLimiter rateLimiter;
    private final DynamicShardConfigManager shardConfigManager;
    private final long metricsReportIntervalMs;

    private transient long lastMetricsReportTime;
    private transient long processedCount;
    private transient long throttledCount;

    public RateLimitProcessFunction(PriorityRateLimiter rateLimiter,
                                     DynamicShardConfigManager shardConfigManager,
                                     long metricsReportIntervalMs) {
        this.rateLimiter = rateLimiter;
        this.shardConfigManager = shardConfigManager;
        this.metricsReportIntervalMs = metricsReportIntervalMs;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        this.lastMetricsReportTime = System.currentTimeMillis();
        this.processedCount = 0;
        this.throttledCount = 0;
    }

    @Override
    public void processElement(TaggedElement element, Context ctx, Collector<TaggedElement> out) throws Exception {
        String streamName = element.getStreamName();
        long e2eLatency = element.getEndToEndLatencyMillis();

        if (rateLimiter.tryAcquire(streamName, TOKEN_COST)) {
            out.collect(element);
            processedCount++;

            if (shardConfigManager != null) {
                double estimatedBackpressure = estimateBackpressure();
                shardConfigManager.recordMetrics(streamName, estimatedBackpressure, e2eLatency, 1);
            }
        } else {
            throttledCount++;
            long retryDelay = computeRetryDelay(streamName);
            ctx.timerService().registerProcessingTimeTimer(
                    ctx.timerService().currentProcessingTime() + retryDelay);

            LOG.debug("Rate limited stream '{}', scheduling retry in {}ms", streamName, retryDelay);
        }

        reportMetricsPeriodically();
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<TaggedElement> out) throws Exception {
        super.onTimer(timestamp, ctx, out);
    }

    private double estimateBackpressure() {
        double total = processedCount + throttledCount;
        if (total == 0) {
            return 0.0;
        }
        return throttledCount / total;
    }

    private long computeRetryDelay(String streamName) {
        double bp = estimateBackpressure();
        if (bp > 0.8) {
            return RETRY_DELAY_MS * 10;
        } else if (bp > 0.5) {
            return RETRY_DELAY_MS * 5;
        }
        return RETRY_DELAY_MS;
    }

    private void reportMetricsPeriodically() {
        long now = System.currentTimeMillis();
        if (now - lastMetricsReportTime >= metricsReportIntervalMs) {
            LOG.info("RateLimit metrics: processed={}, throttled={}, backpressure={}",
                    processedCount, throttledCount, String.format("%.3f", estimateBackpressure()));
            lastMetricsReportTime = now;
            processedCount = 0;
            throttledCount = 0;
        }
    }

    public PriorityRateLimiter getRateLimiter() {
        return rateLimiter;
    }
}
