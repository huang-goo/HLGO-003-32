/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import java.util.Properties;

public class StreamConfig implements Comparable<StreamConfig> {

    private final String streamName;
    private final int priority;
    private final int rateLimitPerSec;
    private final int minGuaranteedQuotaPerSec;
    private final int shardGetRecordsMax;
    private final long shardGetRecordsIntervalMillis;
    private final String initialPosition;
    private final String region;
    private final Properties customProperties;

    private StreamConfig(Builder builder) {
        this.streamName = builder.streamName;
        this.priority = builder.priority;
        this.rateLimitPerSec = builder.rateLimitPerSec;
        this.minGuaranteedQuotaPerSec = builder.minGuaranteedQuotaPerSec;
        this.shardGetRecordsMax = builder.shardGetRecordsMax;
        this.shardGetRecordsIntervalMillis = builder.shardGetRecordsIntervalMillis;
        this.initialPosition = builder.initialPosition;
        this.region = builder.region;
        this.customProperties = builder.customProperties;
    }

    public String getStreamName() {
        return streamName;
    }

    public int getPriority() {
        return priority;
    }

    public int getRateLimitPerSec() {
        return rateLimitPerSec;
    }

    public int getMinGuaranteedQuotaPerSec() {
        return minGuaranteedQuotaPerSec;
    }

    public int getShardGetRecordsMax() {
        return shardGetRecordsMax;
    }

    public long getShardGetRecordsIntervalMillis() {
        return shardGetRecordsIntervalMillis;
    }

    public String getInitialPosition() {
        return initialPosition;
    }

    public String getRegion() {
        return region;
    }

    public Properties getCustomProperties() {
        return customProperties;
    }

    @Override
    public int compareTo(StreamConfig other) {
        return Integer.compare(this.priority, other.priority);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String streamName;
        private int priority = 5;
        private int rateLimitPerSec = Integer.MAX_VALUE;
        private int minGuaranteedQuotaPerSec = 100;
        private int shardGetRecordsMax = 10000;
        private long shardGetRecordsIntervalMillis = 200L;
        private String initialPosition = "LATEST";
        private String region;
        private Properties customProperties = new Properties();

        public Builder streamName(String streamName) {
            this.streamName = streamName;
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder rateLimitPerSec(int rateLimitPerSec) {
            this.rateLimitPerSec = rateLimitPerSec;
            return this;
        }

        public Builder minGuaranteedQuotaPerSec(int minGuaranteedQuotaPerSec) {
            this.minGuaranteedQuotaPerSec = minGuaranteedQuotaPerSec;
            return this;
        }

        public Builder shardGetRecordsMax(int shardGetRecordsMax) {
            this.shardGetRecordsMax = shardGetRecordsMax;
            return this;
        }

        public Builder shardGetRecordsIntervalMillis(long shardGetRecordsIntervalMillis) {
            this.shardGetRecordsIntervalMillis = shardGetRecordsIntervalMillis;
            return this;
        }

        public Builder initialPosition(String initialPosition) {
            this.initialPosition = initialPosition;
            return this;
        }

        public Builder region(String region) {
            this.region = region;
            return this;
        }

        public Builder customProperties(Properties customProperties) {
            this.customProperties = customProperties;
            return this;
        }

        public StreamConfig build() {
            if (streamName == null || streamName.isEmpty()) {
                throw new IllegalArgumentException("streamName must not be null or empty");
            }
            if (priority < 1 || priority > 10) {
                throw new IllegalArgumentException("priority must be between 1 (highest) and 10 (lowest)");
            }
            if (minGuaranteedQuotaPerSec > rateLimitPerSec) {
                throw new IllegalArgumentException(
                    "minGuaranteedQuotaPerSec (" + minGuaranteedQuotaPerSec +
                    ") must not exceed rateLimitPerSec (" + rateLimitPerSec + ")");
            }
            return new StreamConfig(this);
        }
    }

    @Override
    public String toString() {
        return "StreamConfig{stream='" + streamName + "', priority=" + priority +
               ", rateLimit=" + rateLimitPerSec + "/s, minQuota=" + minGuaranteedQuotaPerSec +
               "/s, shardMax=" + shardGetRecordsMax + ", shardInterval=" + shardGetRecordsIntervalMillis + "ms}";
    }
}
