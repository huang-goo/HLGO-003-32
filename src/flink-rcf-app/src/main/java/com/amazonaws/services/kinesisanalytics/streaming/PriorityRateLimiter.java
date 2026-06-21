/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class PriorityRateLimiter {

    private static final Logger LOG = LoggerFactory.getLogger(PriorityRateLimiter.class);

    private final Map<String, StreamQuota> quotas;
    private final int totalCapacityPerSec;
    private final long starvationTimeoutMillis;
    private final double preemptionFactor;

    public PriorityRateLimiter(List<StreamConfig> streamConfigs, int totalCapacityPerSec,
                                long starvationTimeoutMillis, double preemptionFactor) {
        this.totalCapacityPerSec = totalCapacityPerSec;
        this.starvationTimeoutMillis = starvationTimeoutMillis;
        this.preemptionFactor = preemptionFactor;
        this.quotas = new ConcurrentHashMap<>();

        for (StreamConfig config : streamConfigs) {
            quotas.put(config.getStreamName(), new StreamQuota(config));
        }
    }

    public boolean tryAcquire(String streamName, int requestedTokens) {
        StreamQuota quota = quotas.get(streamName);
        if (quota == null) {
            LOG.warn("Unknown stream: {}", streamName);
            return false;
        }

        long now = System.currentTimeMillis();
        refillTokens(quota, now);

        if (quota.availableTokens.get() >= requestedTokens) {
            quota.availableTokens.addAndGet(-requestedTokens);
            quota.lastGrantedMillis.set(now);
            return true;
        }

        if (attemptPriorityPreemption(streamName, requestedTokens, now)) {
            quota.availableTokens.addAndGet(-requestedTokens);
            quota.lastGrantedMillis.set(now);
            return true;
        }

        if (checkStarvationAndForceGrant(quota, requestedTokens, now)) {
            quota.availableTokens.addAndGet(-requestedTokens);
            quota.lastGrantedMillis.set(now);
            return true;
        }

        return false;
    }

    private void refillTokens(StreamQuota quota, long now) {
        long elapsed = now - quota.lastRefillMillis.get();
        if (elapsed <= 0) {
            return;
        }
        double elapsedSeconds = elapsed / 1000.0;
        long tokensToAdd = (long) (elapsedSeconds * quota.effectiveRateLimit);
        if (tokensToAdd > 0 && quota.lastRefillMillis.compareAndSet(
                quota.lastRefillMillis.get(), now)) {
            long current = quota.availableTokens.get();
            long newTokens = Math.min(current + tokensToAdd, quota.effectiveRateLimit * 2);
            quota.availableTokens.set(newTokens);
        }
    }

    private boolean attemptPriorityPreemption(String streamName, int requestedTokens, long now) {
        StreamQuota requester = quotas.get(streamName);

        for (Map.Entry<String, StreamQuota> entry : quotas.entrySet()) {
            String otherStream = entry.getKey();
            StreamQuota other = entry.getValue();

            if (otherStream.equals(streamName)) {
                continue;
            }

            if (requester.config.getPriority() >= other.config.getPriority()) {
                continue;
            }

            long otherSurplus = other.availableTokens.get() - other.config.getMinGuaranteedQuotaPerSec();
            long preemptable = (long) (otherSurplus * preemptionFactor);

            if (preemptable >= requestedTokens) {
                other.availableTokens.addAndGet(-requestedTokens);
                LOG.info("Priority preemption: stream '{}' (priority={}) preempted {} tokens from '{}' (priority={})",
                        streamName, requester.config.getPriority(), requestedTokens,
                        otherStream, other.config.getPriority());
                return true;
            }
        }
        return false;
    }

    private boolean checkStarvationAndForceGrant(StreamQuota quota, int requestedTokens, long now) {
        long timeSinceLastGrant = now - quota.lastGrantedMillis.get();
        if (timeSinceLastGrant > starvationTimeoutMillis) {
            LOG.warn("Starvation detected for stream '{}' - force granting {} tokens (last granted {}ms ago)",
                    quota.config.getStreamName(), requestedTokens, timeSinceLastGrant);
            return true;
        }
        return false;
    }

    public void updateEffectiveRateLimit(String streamName, int newRateLimit) {
        StreamQuota quota = quotas.get(streamName);
        if (quota != null) {
            int clamped = Math.max(quota.config.getMinGuaranteedQuotaPerSec(), newRateLimit);
            quota.effectiveRateLimit = clamped;
            LOG.info("Dynamic rate adjustment: stream '{}' effective rate limit -> {}/s",
                    streamName, clamped);
        }
    }

    public Map<String, RateLimiterMetrics> getMetrics() {
        Map<String, RateLimiterMetrics> metrics = new HashMap<>();
        for (Map.Entry<String, StreamQuota> entry : quotas.entrySet()) {
            StreamQuota q = entry.getValue();
            metrics.put(entry.getKey(), new RateLimiterMetrics(
                    q.config.getStreamName(),
                    q.availableTokens.get(),
                    q.effectiveRateLimit,
                    q.config.getPriority(),
                    System.currentTimeMillis() - q.lastGrantedMillis.get()
            ));
        }
        return metrics;
    }

    private static class StreamQuota {
        final StreamConfig config;
        final AtomicLong availableTokens;
        volatile int effectiveRateLimit;
        final AtomicLong lastRefillMillis;
        final AtomicLong lastGrantedMillis;

        StreamQuota(StreamConfig config) {
            this.config = config;
            this.availableTokens = new AtomicLong(config.getRateLimitPerSec());
            this.effectiveRateLimit = config.getRateLimitPerSec();
            this.lastRefillMillis = new AtomicLong(System.currentTimeMillis());
            this.lastGrantedMillis = new AtomicLong(System.currentTimeMillis());
        }
    }

    public static class RateLimiterMetrics {
        private final String streamName;
        private final long availableTokens;
        private final int effectiveRateLimit;
        private final int priority;
        private final long millisSinceLastGrant;

        public RateLimiterMetrics(String streamName, long availableTokens,
                                   int effectiveRateLimit, int priority, long millisSinceLastGrant) {
            this.streamName = streamName;
            this.availableTokens = availableTokens;
            this.effectiveRateLimit = effectiveRateLimit;
            this.priority = priority;
            this.millisSinceLastGrant = millisSinceLastGrant;
        }

        @Override
        public String toString() {
            return "RateLimiterMetrics{stream='" + streamName + "', availTokens=" + availableTokens +
                   ", effectiveRate=" + effectiveRateLimit + "/s, priority=" + priority +
                   ", lastGrantAgo=" + millisSinceLastGrant + "ms}";
        }
    }
}
