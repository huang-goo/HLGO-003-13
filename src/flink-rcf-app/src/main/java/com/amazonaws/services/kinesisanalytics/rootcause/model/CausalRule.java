/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class CausalRule {
    private String ruleId;
    private String ruleName;
    private String description;
    private int priority;
    private double weight;
    private RuleType ruleType;
    private String sourceNodeId;
    private String targetNodeId;
    private List<String> conditionExpressions;
    private Map<String, String> parameters;
    private long expectedLatencyMs;
    private String explanationTemplate;
    private boolean enabled;
    private long version;
    private String createdAt;
    private String updatedAt;

    public enum RuleType {
        TEMPORAL_CAUSAL,
        STRUCTURAL_CAUSAL,
        CORRELATION_BASED,
        THRESHOLD_BASED,
        PATTERN_MATCH
    }

    public CausalRule() {
        this.conditionExpressions = new ArrayList<>();
        this.parameters = new HashMap<>();
        this.enabled = true;
        this.priority = 5;
        this.weight = 1.0;
    }

    public String getRuleId() {
        return ruleId;
    }

    public void setRuleId(String ruleId) {
        this.ruleId = ruleId;
    }

    public String getRuleName() {
        return ruleName;
    }

    public void setRuleName(String ruleName) {
        this.ruleName = ruleName;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public int getPriority() {
        return priority;
    }

    public void setPriority(int priority) {
        this.priority = priority;
    }

    public double getWeight() {
        return weight;
    }

    public void setWeight(double weight) {
        this.weight = weight;
    }

    public RuleType getRuleType() {
        return ruleType;
    }

    public void setRuleType(RuleType ruleType) {
        this.ruleType = ruleType;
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

    public List<String> getConditionExpressions() {
        return conditionExpressions;
    }

    public void setConditionExpressions(List<String> conditionExpressions) {
        this.conditionExpressions = conditionExpressions;
    }

    public Map<String, String> getParameters() {
        return parameters;
    }

    public void setParameters(Map<String, String> parameters) {
        this.parameters = parameters;
    }

    public long getExpectedLatencyMs() {
        return expectedLatencyMs;
    }

    public void setExpectedLatencyMs(long expectedLatencyMs) {
        this.expectedLatencyMs = expectedLatencyMs;
    }

    public String getExplanationTemplate() {
        return explanationTemplate;
    }

    public void setExplanationTemplate(String explanationTemplate) {
        this.explanationTemplate = explanationTemplate;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public String getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(String createdAt) {
        this.createdAt = createdAt;
    }

    public String getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(String updatedAt) {
        this.updatedAt = updatedAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CausalRule that = (CausalRule) o;
        return ruleId != null ? ruleId.equals(that.ruleId) : that.ruleId == null;
    }

    @Override
    public int hashCode() {
        return ruleId != null ? ruleId.hashCode() : 0;
    }

    @Override
    public String toString() {
        return "CausalRule{" +
                "ruleId='" + ruleId + '\'' +
                ", ruleName='" + ruleName + '\'' +
                ", priority=" + priority +
                ", ruleType=" + ruleType +
                ", sourceNodeId='" + sourceNodeId + '\'' +
                ", targetNodeId='" + targetNodeId + '\'' +
                '}';
    }
}
