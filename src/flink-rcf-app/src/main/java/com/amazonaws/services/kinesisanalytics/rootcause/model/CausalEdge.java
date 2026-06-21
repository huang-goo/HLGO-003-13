/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.HashMap;
import java.util.Map;

public class CausalEdge {
    private String id;
    private String sourceNodeId;
    private String targetNodeId;
    private double weight;
    private long expectedDelayMs;
    private long maxDelayMs;
    private EdgeType type;
    private Map<String, String> attributes;

    public enum EdgeType {
        TEMPORAL_CAUSAL,
        STRUCTURAL_CAUSAL,
        CORRELATION,
        CONDITIONAL_DEPENDENCY
    }

    public CausalEdge() {
        this.attributes = new HashMap<>();
        this.weight = 1.0;
    }

    public CausalEdge(String id, String sourceNodeId, String targetNodeId, EdgeType type) {
        this.id = id;
        this.sourceNodeId = sourceNodeId;
        this.targetNodeId = targetNodeId;
        this.type = type;
        this.weight = 1.0;
        this.attributes = new HashMap<>();
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getSourceNodeId() {
        return sourceNodeId;
    }

    public void setSourceNodeId(String sourceNodeId) {
        this.sourceNodeId = sourceNodeId;
    }

    public String getTargetNodeId() {
        return targetNodeId;
    }

    public void setTargetNodeId(String targetNodeId) {
        this.targetNodeId = targetNodeId;
    }

    public double getWeight() {
        return weight;
    }

    public void setWeight(double weight) {
        this.weight = weight;
    }

    public long getExpectedDelayMs() {
        return expectedDelayMs;
    }

    public void setExpectedDelayMs(long expectedDelayMs) {
        this.expectedDelayMs = expectedDelayMs;
    }

    public long getMaxDelayMs() {
        return maxDelayMs;
    }

    public void setMaxDelayMs(long maxDelayMs) {
        this.maxDelayMs = maxDelayMs;
    }

    public EdgeType getType() {
        return type;
    }

    public void setType(EdgeType type) {
        this.type = type;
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

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CausalEdge that = (CausalEdge) o;
        return id != null ? id.equals(that.id) : that.id == null;
    }

    @Override
    public int hashCode() {
        return id != null ? id.hashCode() : 0;
    }

    @Override
    public String toString() {
        return "CausalEdge{" +
                "id='" + id + '\'' +
                ", sourceNodeId='" + sourceNodeId + '\'' +
                ", targetNodeId='" + targetNodeId + '\'' +
                ", weight=" + weight +
                ", type=" + type +
                '}';
    }
}
