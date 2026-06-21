/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import com.amazonaws.services.kinesisanalytics.rootcause.engine.RootCauseCandidateGenerator;
import com.amazonaws.services.kinesisanalytics.rootcause.loader.RuleHotLoader;
import com.amazonaws.services.kinesisanalytics.rootcause.model.AnomalyEvent;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseAnalysisResult;
import com.amazonaws.services.kinesisanalytics.rootcause.output.RootCauseS3Adapter;
import com.amazonaws.services.kinesisanalytics.rootcause.output.RootCauseTimestreamAdapter;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@SuppressWarnings("serial")
public class RootCauseAnalysisFunction extends RichMapFunction<String, RootCauseAnalysisResult> {
    private static final Logger logger = LoggerFactory.getLogger(RootCauseAnalysisFunction.class);

    private final ParameterTool parameter;
    private transient RootCauseCandidateGenerator candidateGenerator;
    private transient RuleHotLoader ruleLoader;
    private transient Map<String, AnomalyEvent> anomalyEventBuffer;
    private int maxBufferSize;
    private double anomalyThreshold;
    private String ruleConfigPath;
    private boolean enableHotReload;

    public RootCauseAnalysisFunction(ParameterTool parameter) {
        this.parameter = parameter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        maxBufferSize = Integer.parseInt(parameter.get("RootCauseMaxBufferSize", "1000"));
        anomalyThreshold = Double.parseDouble(parameter.get("RootCauseAnomalyThreshold", "3.0"));
        ruleConfigPath = parameter.get("RootCauseRuleConfigPath", "causal-rules.json");
        enableHotReload = Boolean.parseBoolean(parameter.get("RootCauseEnableHotReload", "false"));

        anomalyEventBuffer = new LinkedHashMap<String, AnomalyEvent>() {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, AnomalyEvent> eldest) {
                return size() > maxBufferSize;
            }
        };

        boolean isResource = !ruleConfigPath.startsWith("/");
        ruleLoader = new RuleHotLoader(ruleConfigPath, isResource);
        ruleLoader.load();

        if (enableHotReload && !isResource) {
            try {
                ruleLoader.startHotReload();
                logger.info("Rule hot reload enabled for path: {}", ruleConfigPath);
            } catch (Exception e) {
                logger.warn("Failed to start rule hot reload: {}", e.getMessage());
            }
        }

        candidateGenerator = new RootCauseCandidateGenerator(ruleLoader);
        candidateGenerator.setMaxSearchDepth(Integer.parseInt(
                parameter.get("RootCauseMaxSearchDepth", "5")));
        candidateGenerator.setMaxCandidates(Integer.parseInt(
                parameter.get("RootCauseMaxCandidates", "10")));
        candidateGenerator.setMinConfidenceThreshold(Double.parseDouble(
                parameter.get("RootCauseMinConfidence", "0.1")));

        logger.info("RootCauseAnalysisFunction initialized with config path: {}", ruleConfigPath);
    }

    @Override
    public RootCauseAnalysisResult map(String jsonString) throws Exception {
        JsonObject jsonObject = JsonParser.parseString(jsonString).getAsJsonObject();

        List<AnomalyEvent> detectedAnomalies = extractAnomalies(jsonObject);

        for (AnomalyEvent anomaly : detectedAnomalies) {
            anomalyEventBuffer.put(anomaly.getNodeId(), anomaly);
        }

        RootCauseAnalysisResult finalResult = null;
        for (AnomalyEvent anomaly : detectedAnomalies) {
            if (anomaly.getAnomalyScore() >= anomalyThreshold) {
                RootCauseAnalysisResult result = candidateGenerator.analyze(
                        anomaly, anomalyEventBuffer);

                if (finalResult == null ||
                        result.getTotalCandidates() > finalResult.getTotalCandidates()) {
                    finalResult = result;
                }
            }
        }

        if (finalResult == null) {
            finalResult = createNoAnomalyResult(jsonObject);
        }

        return finalResult;
    }

    private List<AnomalyEvent> extractAnomalies(JsonObject jsonObject) {
        List<AnomalyEvent> anomalies = new ArrayList<>();
        long timestamp = System.currentTimeMillis();

        if (jsonObject.has("timestamp")) {
            try {
                timestamp = jsonObject.get("timestamp").getAsLong();
            } catch (Exception e) {
                logger.debug("Failed to parse timestamp, using current time");
            }
        }

        double scoreStream6 = getAnomalyScore(jsonObject, "anomaly_score_stream6");
        if (scoreStream6 > 0) {
            AnomalyEvent event = createAnomalyEvent(
                    "anomaly_stream6", "stream6", "anomaly_score_stream6",
                    scoreStream6, anomalyThreshold, timestamp, "xmeas_6_to_9");
            anomalies.add(event);
        }

        double scoreStream9 = getAnomalyScore(jsonObject, "anomaly_score_stream9");
        if (scoreStream9 > 0) {
            AnomalyEvent event = createAnomalyEvent(
                    "anomaly_stream9", "stream9", "anomaly_score_stream9",
                    scoreStream9, anomalyThreshold, timestamp, "xmeas_10_to_13");
            anomalies.add(event);
        }

        double scoreStream11 = getAnomalyScore(jsonObject, "anomaly_score_stream_11");
        if (scoreStream11 > 0) {
            AnomalyEvent event = createAnomalyEvent(
                    "anomaly_stream11", "stream11", "anomaly_score_stream_11",
                    scoreStream11, anomalyThreshold, timestamp, "xmeas_15_to_19");
            anomalies.add(event);
        }

        return anomalies;
    }

    private AnomalyEvent createAnomalyEvent(String nodeId, String streamId, String metricName,
                                             double score, double threshold, long timestamp,
                                             String relatedMetrics) {
        AnomalyEvent event = new AnomalyEvent();
        event.setEventId(UUID.randomUUID().toString());
        event.setNodeId(nodeId);
        event.setStreamId(streamId);
        event.setMetricName(metricName);
        event.setAnomalyScore(score);
        event.setThreshold(threshold);
        event.setTimestamp(timestamp);
        event.setSeverity(AnomalyEvent.determineSeverity(score, threshold));
        event.addAttribute("relatedMetrics", relatedMetrics);
        return event;
    }

    private double getAnomalyScore(JsonObject jsonObject, String key) {
        if (jsonObject.has(key)) {
            try {
                return jsonObject.get(key).getAsDouble();
            } catch (Exception e) {
                logger.debug("Failed to parse anomaly score for key: {}", key);
            }
        }
        return 0.0;
    }

    private RootCauseAnalysisResult createNoAnomalyResult(JsonObject jsonObject) {
        RootCauseAnalysisResult result = new RootCauseAnalysisResult();
        result.setAnalysisId(UUID.randomUUID().toString());
        result.setAnalysisTimestamp(System.currentTimeMillis());
        result.setTotalCandidates(0);
        result.setCandidates(new ArrayList<>());
        result.setAnalysisMethod("no_anomaly_detected");
        result.setProcessingTimeMs(0);
        return result;
    }

    public static List<TimestreamPoint> toTimestreamPoints(RootCauseAnalysisResult result) {
        return RootCauseTimestreamAdapter.toTimestreamPoints(result);
    }

    public static String toS3Json(RootCauseAnalysisResult result) {
        return RootCauseS3Adapter.toJsonString(result);
    }

    @Override
    public void close() throws Exception {
        if (ruleLoader != null && enableHotReload) {
            ruleLoader.stopHotReload();
        }
        super.close();
    }
}
