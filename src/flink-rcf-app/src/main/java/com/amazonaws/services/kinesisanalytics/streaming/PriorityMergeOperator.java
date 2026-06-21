/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

public class PriorityMergeOperator extends ProcessFunction<TaggedElement, TaggedElement> {

    private static final Logger LOG = LoggerFactory.getLogger(PriorityMergeOperator.class);

    private final long starvationTimeoutMillis;
    private final int maxBufferCapacity;
    private final long latencySlaMillis;

    private transient PriorityQueue<BufferedElement> priorityQueue;
    private transient Map<String, Long> lastEmitTimestamps;
    private transient Map<String, Long> starvationWaitStart;
    private transient long totalEmitted;
    private transient long totalDroppedDueToSla;
    private transient long totalStarvationRescues;

    private static final OutputTag<TaggedElement> LATENCY_BREACH_OUTPUT =
            new OutputTag<TaggedElement>("latency-breach") {};

    public PriorityMergeOperator(long starvationTimeoutMillis, int maxBufferCapacity, long latencySlaMillis) {
        this.starvationTimeoutMillis = starvationTimeoutMillis;
        this.maxBufferCapacity = maxBufferCapacity;
        this.latencySlaMillis = latencySlaMillis;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        priorityQueue = new PriorityQueue<>(Comparator
                .<BufferedElement>comparingInt(e -> e.element.getPriority())
                .thenComparingLong(e -> e.element.getIngestTimestampMillis()));
        lastEmitTimestamps = new HashMap<>();
        starvationWaitStart = new HashMap<>();
        totalEmitted = 0;
        totalDroppedDueToSla = 0;
        totalStarvationRescues = 0;
    }

    @Override
    public void processElement(TaggedElement element, Context ctx, Collector<TaggedElement> out) throws Exception {
        long now = System.currentTimeMillis();
        String stream = element.getStreamName();

        long e2eLatency = now - element.getIngestTimestampMillis();
        if (e2eLatency > latencySlaMillis) {
            totalDroppedDueToSla++;
            ctx.output(LATENCY_BREACH_OUTPUT, element);
            LOG.debug("SLA breach on stream '{}': e2e latency {}ms > {}ms",
                    stream, e2eLatency, latencySlaMillis);
            return;
        }

        if (priorityQueue.size() >= maxBufferCapacity) {
            BufferedElement lowest = drainLowestPriorityExpiredElement(now);
            if (lowest != null) {
                out.collect(lowest.element);
                totalEmitted++;
            } else {
                LOG.warn("Buffer full, dropping element from stream '{}'", stream);
                return;
            }
        }

        if (!starvationWaitStart.containsKey(stream)) {
            starvationWaitStart.put(stream, now);
        }

        priorityQueue.offer(new BufferedElement(element, now));

        flushEligibleElements(out, now);
    }

    private void flushEligibleElements(Collector<TaggedElement> out, long now) {
        List<String> starvingStreams = findStarvingStreams(now);

        while (!priorityQueue.isEmpty()) {
            BufferedElement head = priorityQueue.peek();
            String headStream = head.element.getStreamName();

            boolean isStarving = starvingStreams.contains(headStream);
            boolean isHighestPriority = true;

            if (!isStarving) {
                for (BufferedElement be : priorityQueue) {
                    if (!be.element.getStreamName().equals(headStream) &&
                        starvingStreams.contains(be.element.getStreamName())) {
                        isHighestPriority = false;
                        break;
                    }
                }
            }

            if (isStarving || isHighestPriority) {
                BufferedElement emitted = priorityQueue.poll();
                if (emitted != null) {
                    if (isStarving && !isHighestPriorityByPriority(emitted)) {
                        totalStarvationRescues++;
                    }
                    out.collect(emitted.element);
                    totalEmitted++;
                    lastEmitTimestamps.put(emitted.element.getStreamName(), now);
                    starvationWaitStart.remove(emitted.element.getStreamName());
                }
            } else {
                break;
            }
        }
    }

    private boolean isHighestPriorityByPriority(BufferedElement element) {
        for (BufferedElement be : priorityQueue) {
            if (be != element && be.element.getPriority() < element.element.getPriority()) {
                return false;
            }
        }
        return true;
    }

    private List<String> findStarvingStreams(long now) {
        List<String> starving = new ArrayList<>();
        for (Map.Entry<String, Long> entry : starvationWaitStart.entrySet()) {
            long waitTime = now - entry.getValue();
            if (waitTime > starvationTimeoutMillis) {
                starving.add(entry.getKey());
                LOG.debug("Stream '{}' is starving: waited {}ms > timeout {}ms",
                        entry.getKey(), waitTime, starvationTimeoutMillis);
            }
        }
        return starving;
    }

    private BufferedElement drainLowestPriorityExpiredElement(long now) {
        BufferedElement lowest = null;
        for (BufferedElement be : priorityQueue) {
            long age = now - be.enqueueTimeMillis;
            if (lowest == null ||
                be.element.getPriority() > lowest.element.getPriority() ||
                (be.element.getPriority() == lowest.element.getPriority() && age > (now - lowest.enqueueTimeMillis))) {
                lowest = be;
            }
        }
        if (lowest != null) {
            priorityQueue.remove(lowest);
        }
        return lowest;
    }

    public static OutputTag<TaggedElement> getLatencyBreachOutputTag() {
        return LATENCY_BREACH_OUTPUT;
    }

    private static class BufferedElement {
        final TaggedElement element;
        final long enqueueTimeMillis;

        BufferedElement(TaggedElement element, long enqueueTimeMillis) {
            this.element = element;
            this.enqueueTimeMillis = enqueueTimeMillis;
        }
    }
}
