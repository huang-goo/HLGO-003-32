/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.apache.flink.annotation.Public;

import java.io.Serializable;

@Public
public class TaggedElement implements Serializable {

    private static final long serialVersionUID = 1L;

    private String streamName;
    private int priority;
    private long ingestTimestampMillis;
    private String payload;

    public TaggedElement() {}

    public TaggedElement(String streamName, int priority, long ingestTimestampMillis, String payload) {
        this.streamName = streamName;
        this.priority = priority;
        this.ingestTimestampMillis = ingestTimestampMillis;
        this.payload = payload;
    }

    public String getStreamName() {
        return streamName;
    }

    public void setStreamName(String streamName) {
        this.streamName = streamName;
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public long getIngestTimestampMillis() {
        return ingestTimestampMillis;
    }

    public void setIngestTimestampMillis(long ingestTimestampMillis) {
        this.ingestTimestampMillis = ingestTimestampMillis;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public long getEndToEndLatencyMillis() {
        return System.currentTimeMillis() - ingestTimestampMillis;
    }

    @Override
    public String toString() {
        return "TaggedElement{stream='" + streamName + "', priority=" + priority +
               ", e2eLatency=" + getEndToEndLatencyMillis() + "ms}";
    }
}
