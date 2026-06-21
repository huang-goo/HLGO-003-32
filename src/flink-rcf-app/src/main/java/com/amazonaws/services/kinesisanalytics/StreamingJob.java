/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics;

import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.runner.LineTransformer;
import com.amazonaws.services.kinesisanalytics.flink.connectors.producer.FlinkKinesisFirehoseProducer;
import com.amazonaws.services.kinesisanalytics.operators.AnomalyDetector;
import com.amazonaws.services.kinesisanalytics.operators.AnomalyJsonToTimestreamPayloadFn;
import com.amazonaws.services.kinesisanalytics.operators.CountMeasuresWindowFunction;
import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import com.amazonaws.services.kinesisanalytics.streaming.DynamicShardConfigManager;
import com.amazonaws.services.kinesisanalytics.streaming.PriorityMergeOperator;
import com.amazonaws.services.kinesisanalytics.streaming.PriorityRateLimiter;
import com.amazonaws.services.kinesisanalytics.streaming.RateLimitProcessFunction;
import com.amazonaws.services.kinesisanalytics.streaming.StreamConfig;
import com.amazonaws.services.kinesisanalytics.streaming.StreamConfigParser;
import com.amazonaws.services.kinesisanalytics.streaming.TaggedElement;
import com.amazonaws.services.kinesisanalytics.utils.ParameterToolUtils;
import com.amazonaws.services.timestream.TimestreamSink;
import com.amazonaws.services.timestream.TimestreamInitializer;
import com.amazonaws.services.timestream.TimestreamPoint;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.dataformat.csv.CsvSchema.Builder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.connectors.kinesis.FlinkKinesisConsumer;
import org.apache.flink.streaming.connectors.kinesis.config.AWSConfigConstants;
import org.apache.flink.streaming.connectors.kinesis.config.ConsumerConfigConstants;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

public class StreamingJob extends AnomalyDetector {

	public StreamingJob(ParameterTool parameter) {
		super(parameter, AnomalyScoreTransformer::new);
	}

	public static class AnomalyScoreTransformer implements LineTransformer {
		private final RandomCutForest forest;

		public AnomalyScoreTransformer(RandomCutForest forest) {
			this.forest = forest;
		}

		@Override
		public List<String> getResultValues(double... point) {
			double score = forest.getAnomalyScore(point);
			forest.update(point);
			return Collections.singletonList(Double.toString(score));
		}

		@Override
		public List<String> getEmptyResultValue() {
			return Collections.singletonList("NA");
		}

		@Override
		public List<String> getResultColumnNames() {
			return Collections.singletonList("anomaly_score");
		}

		@Override
		public RandomCutForest getForest() {
			return forest;
		}
	}

	private static final String DEFAULT_STREAM_NAME = "tep-ingest";
	private static final String DEFAULT_REGION_NAME = "eu-central-1";
	private static final String sideOutputDeliveryStreamName = "flinkSideDeliveryStream";

	private static final long STARVATION_TIMEOUT_MILLIS = 30_000L;
	private static final long LATENCY_SLA_MILLIS = 5_000L;
	private static final int MERGE_BUFFER_CAPACITY = 10_000;
	private static final long SHARD_ADJUSTMENT_INTERVAL_MILLIS = 30_000L;
	private static final long METRICS_REPORT_INTERVAL_MS = 60_000L;
	private static final double PREEMPTION_FACTOR = 0.7;

	public static DataStream<String> createKinesisSource(StreamExecutionEnvironment env, ParameterTool parameter)
			throws Exception {

		Properties kinesisConsumerConfig = new Properties();
		kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_REGION,
				parameter.get("KinesisRegion", DEFAULT_REGION_NAME));
		kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER, "AUTO");

		String adaptiveReadSettingStr = parameter.get("SHARD_USE_ADAPTIVE_READS", "false");

		if (adaptiveReadSettingStr.equals("true")) {
			kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_USE_ADAPTIVE_READS, "true");
		} else {
			kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_INTERVAL_MILLIS,
					parameter.get("SHARD_GETRECORDS_INTERVAL_MILLIS", "1000"));
			kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_MAX,
					parameter.get("SHARD_GETRECORDS_MAX", "10000"));
			kinesisConsumerConfig.setProperty(ConsumerConfigConstants.STREAM_INITIAL_POSITION, "LATEST");
		}

		DataStream<String> kinesisStream = env.addSource(new FlinkKinesisConsumer<>(
				parameter.get("InputStreamName", DEFAULT_STREAM_NAME),
				new SimpleStringSchema(),
				kinesisConsumerConfig)).name("KinesisSource");

		return kinesisStream;
	}

	public static DataStream<TaggedElement> createKinesisSource(
			StreamExecutionEnvironment env,
			List<StreamConfig> streamConfigs,
			PriorityRateLimiter rateLimiter,
			DynamicShardConfigManager shardConfigManager) throws Exception {

		if (streamConfigs == null || streamConfigs.isEmpty()) {
			throw new IllegalArgumentException("streamConfigs must not be null or empty");
		}

		if (streamConfigs.size() == 1) {
			return createSingleStreamSource(env, streamConfigs.get(0));
		}

		return createMultiStreamSource(env, streamConfigs, rateLimiter, shardConfigManager);
	}

	private static DataStream<TaggedElement> createSingleStreamSource(
			StreamExecutionEnvironment env, StreamConfig config) throws Exception {

		Properties consumerProps = buildConsumerProperties(config);

		DataStream<String> rawStream = env.addSource(new FlinkKinesisConsumer<>(
				config.getStreamName(),
				new SimpleStringSchema(),
				consumerProps)).name("KinesisSource-" + config.getStreamName());

		return rawStream.process(new ProcessFunction<String, TaggedElement>() {
			@Override
			public void processElement(String value, Context ctx, Collector<TaggedElement> out) {
				out.collect(new TaggedElement(
						config.getStreamName(),
						config.getPriority(),
						System.currentTimeMillis(),
						value));
			}
		}).name("Tag-" + config.getStreamName());
	}

	private static DataStream<TaggedElement> createMultiStreamSource(
			StreamExecutionEnvironment env,
			List<StreamConfig> streamConfigs,
			PriorityRateLimiter rateLimiter,
			DynamicShardConfigManager shardConfigManager) throws Exception {

		List<DataStream<TaggedElement>> taggedStreams = new ArrayList<>();

		for (StreamConfig config : streamConfigs) {
			Properties consumerProps = buildConsumerProperties(config);

			DataStream<String> rawStream = env.addSource(new FlinkKinesisConsumer<>(
					config.getStreamName(),
					new SimpleStringSchema(),
					consumerProps)).name("KinesisSource-" + config.getStreamName());

			DataStream<TaggedElement> taggedStream = rawStream.process(
					new ProcessFunction<String, TaggedElement>() {
						@Override
						public void processElement(String value, Context ctx, Collector<TaggedElement> out) {
							out.collect(new TaggedElement(
									config.getStreamName(),
									config.getPriority(),
									System.currentTimeMillis(),
									value));
						}
					}).name("Tag-" + config.getStreamName());

			taggedStreams.add(taggedStream);
		}

		DataStream<TaggedElement> unionStream = taggedStreams.get(0);
		for (int i = 1; i < taggedStreams.size(); i++) {
			unionStream = unionStream.union(taggedStreams.get(i));
		}

		DataStream<TaggedElement> rateLimitedStream = unionStream.process(
				new RateLimitProcessFunction(rateLimiter, shardConfigManager, METRICS_REPORT_INTERVAL_MS))
				.name("RateLimiter");

		SingleOutputStreamOperator<TaggedElement> mergedStream = rateLimitedStream.process(
				new PriorityMergeOperator(STARVATION_TIMEOUT_MILLIS, MERGE_BUFFER_CAPACITY, LATENCY_SLA_MILLIS))
				.name("PriorityMerge");

		DataStream<TaggedElement> latencyBreaches = mergedStream.getSideOutput(
				PriorityMergeOperator.getLatencyBreachOutputTag());

		return mergedStream;
	}

	private static Properties buildConsumerProperties(StreamConfig config) {
		Properties props = new Properties();
		props.setProperty(AWSConfigConstants.AWS_REGION, config.getRegion());
		props.setProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER, "AUTO");
		props.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_INTERVAL_MILLIS,
				String.valueOf(config.getShardGetRecordsIntervalMillis()));
		props.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_MAX,
				String.valueOf(config.getShardGetRecordsMax()));
		props.setProperty(ConsumerConfigConstants.STREAM_INITIAL_POSITION, config.getInitialPosition());

		if (config.getCustomProperties() != null) {
			for (String key : config.getCustomProperties().stringPropertyNames()) {
				props.setProperty(key, config.getCustomProperties().getProperty(key));
			}
		}

		return props;
	}

	private static FlinkKinesisFirehoseProducer<String> createFirehoseSinkFromStaticConfig(ParameterTool parameter) {

		Properties outputProperties = new Properties();
		outputProperties.setProperty(ConsumerConfigConstants.AWS_REGION, parameter.get("KinesisRegion", DEFAULT_REGION_NAME));

		FlinkKinesisFirehoseProducer<String> sink = new FlinkKinesisFirehoseProducer<>(parameter.get("SideCSVDeliveryStreamName", sideOutputDeliveryStreamName),
				new SimpleStringSchema(), outputProperties);
		return sink;
	}

	@SuppressWarnings({ "serial" })
	public static void main(String[] args) throws Exception {
		
		final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
		env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
				  5,
				  Time.of(10, TimeUnit.SECONDS)
		));

		ParameterTool parameter;

	    if (env instanceof LocalStreamEnvironment) {
	    	parameter = ParameterToolUtils.fromArgsAndApplicationProperties(args);
	    } else {
	      Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();

	      Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");

	      if (flinkProperties == null) {
	        throw new RuntimeException("Unable to load FlinkApplicationProperties properties from the Kinesis Analytics Runtime.");
	      }

	      parameter = ParameterToolUtils.fromApplicationProperties(flinkProperties);
	    }
	    ArrayList<String> params = new ArrayList<String>();
		String nl = "\n";
		
		params.add(nl+"InputStreamName: "+parameter.get("InputStreamName")+nl);
		params.add("InputStreamNames: "+parameter.get("InputStreamNames","")+nl);
		params.add("SideCSVDeliveryStreamName: "+parameter.get("SideCSVDeliveryStreamName")+nl);
		params.add("TimeStreamRegion: "+parameter.get("TimeStreamRegion")+nl);
		params.add("TimeStreamDbName: "+parameter.get("TimeStreamDbName")+nl);
		params.add("TimeStreamTableName: "+parameter.get("TimeStreamTableName")+nl);
		params.add("TimeStreamIngestBatchSize: "+parameter.get("TimeStreamIngestBatchSize")+nl);
		params.add("KinesisRegion: "+parameter.get("KinesisRegion")+nl);
		params.add("RcfShingleSize: "+parameter.get("RcfShingleSize")+nl);
		params.add("RcfShingleCyclic: "+parameter.get("RcfShingleCyclic")+nl);
		params.add("RcfNumberOfTrees: "+parameter.get("RcfNumberOfTrees")+nl);
		params.add("RcfSampleSize: "+parameter.get("RcfSampleSize")+nl);
		params.add("RcfLambda: "+parameter.get("RcfLambda")+nl);
		params.add("RcfRandomSeed: "+parameter.get("RcfRandomSeed")+nl);
		
		System.out.println("APPLICATION PARAMETERS: "+nl+params);

	    
		String region = parameter.get("TimeStreamRegion", "eu-central-1").toString();
		String databaseName = parameter.get("TimeStreamDbName", "kdaflink").toString();
		String tableName = parameter.get("TimeStreamTableName", "kinesisdata1").toString();
		int batchSize = Integer.parseInt(parameter.get("TimeStreamIngestBatchSize", "50"));

		TimestreamInitializer timestreamInitializer = new TimestreamInitializer(region);
		timestreamInitializer.createDatabase(databaseName);
		timestreamInitializer.createTable(databaseName, tableName);

		List<StreamConfig> streamConfigs = StreamConfigParser.parse(parameter);

		final OutputTag<String> outputTag = new OutputTag<String>("side-output") {};

		if (streamConfigs.size() > 1) {
			runMultiStreamPipeline(env, parameter, streamConfigs, region, databaseName, tableName, batchSize, outputTag);
		} else {
			runSingleStreamPipeline(env, parameter, region, databaseName, tableName, batchSize, outputTag);
		}

		System.out.println(env.getExecutionPlan());
		
		env.execute("Amazon Timestream Flink Anomaly Detection Sink");
	}

	private static void runMultiStreamPipeline(
			StreamExecutionEnvironment env,
			ParameterTool parameter,
			List<StreamConfig> streamConfigs,
			String region, String databaseName, String tableName, int batchSize,
			OutputTag<String> outputTag) throws Exception {

		int totalCapacity = streamConfigs.stream()
				.mapToInt(StreamConfig::getRateLimitPerSec)
				.min()
				.orElse(Integer.MAX_VALUE) * streamConfigs.size();

		PriorityRateLimiter rateLimiter = new PriorityRateLimiter(
				streamConfigs, totalCapacity, STARVATION_TIMEOUT_MILLIS, PREEMPTION_FACTOR);

		DynamicShardConfigManager shardConfigManager = new DynamicShardConfigManager(
				streamConfigs, SHARD_ADJUSTMENT_INTERVAL_MILLIS);
		shardConfigManager.start();

		Runtime.getRuntime().addShutdownHook(new Thread(shardConfigManager::stop));

		DataStream<TaggedElement> taggedSource = createKinesisSource(env, streamConfigs, rateLimiter, shardConfigManager);

		DataStream<String> input = taggedSource.process(
				new ProcessFunction<TaggedElement, String>() {
					@Override
					public void processElement(TaggedElement element, Context ctx, Collector<String> out) throws Exception {
						out.collect(element.getPayload());
						JsonNode jsonTree = new ObjectMapper().readTree(element.getPayload());
						Builder csvSchemaBuilder = CsvSchema.builder();
						jsonTree.fieldNames().forEachRemaining(fieldName -> {csvSchemaBuilder.addColumn(fieldName);});
						CsvSchema csvSchema = csvSchemaBuilder.build();
						CsvMapper csvMapper = new CsvMapper();
						String csvOut = csvMapper.writerFor(JsonNode.class)
						  .with(csvSchema)
						  .writeValueAsString(jsonTree);
						ctx.output(outputTag, csvOut);
					}
				}).name("TaggedCsvEmitter");

		DataStream<List<TimestreamPoint>> mainStream = taggedSource
				.map(element -> element.getPayload())
				.map(new AnomalyJsonToTimestreamPayloadFn(parameter)).name("MaptoTimestreamPayload");

		mainStream.countWindowAll(50, 50).process(new CountMeasuresWindowFunction()).name("CountMeasuresWindowFunction");

		mainStream.addSink(new TimestreamSink(region, databaseName, tableName, batchSize)).name("TimeStreamSink");

		DataStream<String> sideStream = ((SingleOutputStreamOperator<String>) input).getSideOutput(outputTag);
		sideStream.addSink(createFirehoseSinkFromStaticConfig(parameter)).name("FireHoseSink");
	}

	private static void runSingleStreamPipeline(
			StreamExecutionEnvironment env,
			ParameterTool parameter,
			String region, String databaseName, String tableName, int batchSize,
			OutputTag<String> outputTag) throws Exception {

		DataStream<String> input = createKinesisSource(env, parameter)
				.process(new ProcessFunction<String, String>() {
				@Override
				public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
					out.collect(value);
					JsonNode jsonTree = new ObjectMapper().readTree(value);
					Builder csvSchemaBuilder = CsvSchema.builder();
					jsonTree.fieldNames().forEachRemaining(fieldName -> {csvSchemaBuilder.addColumn(fieldName);} );
					CsvSchema csvSchema = csvSchemaBuilder.build();
					CsvMapper csvMapper = new CsvMapper();
					String csvOut = csvMapper.writerFor(JsonNode.class)
					  .with(csvSchema)
					  .writeValueAsString(jsonTree);
					ctx.output(outputTag, csvOut);
				}
			}).name("rawCsvEmitter");

		DataStream<List<TimestreamPoint>> mainStream = createKinesisSource(env, parameter)
				.map(new AnomalyJsonToTimestreamPayloadFn(parameter)).name("MaptoTimestreamPayload");
		
		mainStream.countWindowAll(50, 50).process(new CountMeasuresWindowFunction()).name("CountMeasuresWindowFunction");

		mainStream.addSink(new TimestreamSink(region, databaseName, tableName, batchSize)).name("TimeStreamSink");

		DataStream<String> sideStream = ((SingleOutputStreamOperator<String>) input).getSideOutput(outputTag);
		sideStream.addSink(createFirehoseSinkFromStaticConfig(parameter)).name("FireHoseSink");
	}

}
