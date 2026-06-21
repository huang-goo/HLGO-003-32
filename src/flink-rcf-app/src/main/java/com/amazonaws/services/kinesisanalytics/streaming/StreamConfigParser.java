/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.streaming;

import org.apache.flink.api.java.utils.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class StreamConfigParser {

    private static final Logger LOG = LoggerFactory.getLogger(StreamConfigParser.class);

    public static List<StreamConfig> parse(ParameterTool parameter) {
        List<StreamConfig> configs = new ArrayList<>();

        String streamList = parameter.get("InputStreamNames", "");
        String defaultRegion = parameter.get("KinesisRegion", "eu-central-1");

        if (streamList.isEmpty()) {
            String singleStream = parameter.get("InputStreamName", "");
            if (!singleStream.isEmpty()) {
                configs.add(buildFromParams(singleStream, 1, parameter, defaultRegion));
                LOG.info("Single-stream mode: {}", singleStream);
            }
            return configs;
        }

        String[] streamNames = streamList.split(",");
        for (int i = 0; i < streamNames.length; i++) {
            String streamName = streamNames[i].trim();
            if (streamName.isEmpty()) {
                continue;
            }
            configs.add(buildFromParams(streamName, i + 1, parameter, defaultRegion));
        }

        LOG.info("Multi-stream mode: {} streams configured", configs.size());
        return configs;
    }

    private static StreamConfig buildFromParams(String streamName, int index, ParameterTool parameter, String defaultRegion) {
        String prefix = "stream." + streamName + ".";

        int priority = parameter.getInt(prefix + "priority", 5);
        int rateLimit = parameter.getInt(prefix + "rateLimitPerSec", Integer.MAX_VALUE);
        int minQuota = parameter.getInt(prefix + "minGuaranteedQuotaPerSec", 100);
        int shardMax = parameter.getInt(prefix + "shardGetRecordsMax",
                parameter.getInt("SHARD_GETRECORDS_MAX", 10000));
        long shardInterval = parameter.getLong(prefix + "shardGetRecordsIntervalMillis",
                parameter.getLong("SHARD_GETRECORDS_INTERVAL_MILLIS", 200L));
        String initialPosition = parameter.get(prefix + "initialPosition", "LATEST");
        String region = parameter.get(prefix + "region", defaultRegion);

        StreamConfig config = StreamConfig.builder()
                .streamName(streamName)
                .priority(priority)
                .rateLimitPerSec(rateLimit)
                .minGuaranteedQuotaPerSec(minQuota)
                .shardGetRecordsMax(shardMax)
                .shardGetRecordsIntervalMillis(shardInterval)
                .initialPosition(initialPosition)
                .region(region)
                .build();

        LOG.info("Parsed stream config: {}", config);
        return config;
    }
}
