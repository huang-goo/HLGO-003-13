/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.HashMap;
import java.util.Map;

public class AnomalyEvent {
    private String eventId;
    private String nodeId;
    private String streamId;
    private String metricName;
    private double anomalyScore;
    private double threshold;
    private long timestamp;
    private AnomalySeverity severity;
    private Map<String, String> attributes;
    private double metricValue;

    public enum AnomalySeverity {
        LOW,
        MEDIUM,
        HIGH,
        CRITICAL
    }

    public AnomalyEvent() {
        this.attributes = new HashMap<>();
    }

    public AnomalyEvent(String eventId, String nodeId, long timestamp, double anomalyScore) {
        this.eventId = eventId;
        this.nodeId = nodeId;
        this.timestamp = timestamp;
        this.anomalyScore = anomalyScore;
        this.attributes = new HashMap<>();
    }

    public static AnomalySeverity determineSeverity(double score, double threshold) {
        double ratio = score / threshold;
        if (ratio >= 3.0) {
            return AnomalySeverity.CRITICAL;
        } else if (ratio >= 2.0) {
            return AnomalySeverity.HIGH;
        } else if (ratio >= 1.5) {
            return AnomalySeverity.MEDIUM;
        } else {
            return AnomalySeverity.LOW;
        }
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public String getMetricName() {
        return metricName;
    }

    public void setMetricName(String metricName) {
        this.metricName = metricName;
    }

    public double getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(double anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public double getThreshold() {
        return threshold;
    }

    public void setThreshold(double threshold) {
        this.threshold = threshold;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public AnomalySeverity getSeverity() {
        return severity;
    }

    public void setSeverity(AnomalySeverity severity) {
        this.severity = severity;
    }

    public Map<String, String> getAttributes() {
        return attributes;
    }

    public void setAttributes(Map<String, String> attributes) {
        this.attributes = attributes;
    }

    public void addAttribute(String key, String value) {
        this.attributes.put(key, value);
    }

    public String getAttribute(String key) {
        return this.attributes.get(key);
    }

    public double getMetricValue() {
        return metricValue;
    }

    public void setMetricValue(double metricValue) {
        this.metricValue = metricValue;
    }

    @Override
    public String toString() {
        return "AnomalyEvent{" +
                "eventId='" + eventId + '\'' +
                ", nodeId='" + nodeId + '\'' +
                ", anomalyScore=" + anomalyScore +
                ", timestamp=" + timestamp +
                ", severity=" + severity +
                '}';
    }
}
