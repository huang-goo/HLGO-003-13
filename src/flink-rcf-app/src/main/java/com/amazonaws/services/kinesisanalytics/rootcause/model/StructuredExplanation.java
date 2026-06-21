/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class StructuredExplanation {
    private String summary;
    private String detailedDescription;
    private List<ExplanationStep> reasoningSteps;
    private Map<String, String> evidence;
    private List<String> affectedComponents;
    private double confidenceLevel;
    private String recommendation;

    public StructuredExplanation() {
        this.reasoningSteps = new ArrayList<>();
        this.evidence = new HashMap<>();
        this.affectedComponents = new ArrayList<>();
    }

    public static class ExplanationStep {
        private int stepNumber;
        private String stepType;
        private String description;
        private Map<String, String> details;
        private double confidence;

        public ExplanationStep() {
            this.details = new HashMap<>();
        }

        public ExplanationStep(int stepNumber, String stepType, String description) {
            this.stepNumber = stepNumber;
            this.stepType = stepType;
            this.description = description;
            this.details = new HashMap<>();
            this.confidence = 1.0;
        }

        public int getStepNumber() {
            return stepNumber;
        }

        public void setStepNumber(int stepNumber) {
            this.stepNumber = stepNumber;
        }

        public String getStepType() {
            return stepType;
        }

        public void setStepType(String stepType) {
            this.stepType = stepType;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(String description) {
            this.description = description;
        }

        public Map<String, String> getDetails() {
            return details;
        }

        public void setDetails(Map<String, String> details) {
            this.details = details;
        }

        public void addDetail(String key, String value) {
            this.details.put(key, value);
        }

        public double getConfidence() {
            return confidence;
        }

        public void setConfidence(double confidence) {
            this.confidence = confidence;
        }
    }

    public String getSummary() {
        return summary;
    }

    public void setSummary(String summary) {
        this.summary = summary;
    }

    public String getDetailedDescription() {
        return detailedDescription;
    }

    public void setDetailedDescription(String detailedDescription) {
        this.detailedDescription = detailedDescription;
    }

    public List<ExplanationStep> getReasoningSteps() {
        return reasoningSteps;
    }

    public void setReasoningSteps(List<ExplanationStep> reasoningSteps) {
        this.reasoningSteps = reasoningSteps;
    }

    public void addReasoningStep(ExplanationStep step) {
        this.reasoningSteps.add(step);
    }

    public Map<String, String> getEvidence() {
        return evidence;
    }

    public void setEvidence(Map<String, String> evidence) {
        this.evidence = evidence;
    }

    public void addEvidence(String key, String value) {
        this.evidence.put(key, value);
    }

    public List<String> getAffectedComponents() {
        return affectedComponents;
    }

    public void setAffectedComponents(List<String> affectedComponents) {
        this.affectedComponents = affectedComponents;
    }

    public void addAffectedComponent(String component) {
        this.affectedComponents.add(component);
    }

    public double getConfidenceLevel() {
        return confidenceLevel;
    }

    public void setConfidenceLevel(double confidenceLevel) {
        this.confidenceLevel = confidenceLevel;
    }

    public String getRecommendation() {
        return recommendation;
    }

    public void setRecommendation(String recommendation) {
        this.recommendation = recommendation;
    }

    public String toJsonString() {
        StringBuilder sb = new StringBuilder();
        sb.append("{");
        sb.append("\"summary\":\"").append(escapeJson(summary)).append("\",");
        sb.append("\"confidenceLevel\":").append(confidenceLevel).append(",");
        sb.append("\"reasoningSteps\":[");
        for (int i = 0; i < reasoningSteps.size(); i++) {
            ExplanationStep step = reasoningSteps.get(i);
            if (i > 0) sb.append(",");
            sb.append("{");
            sb.append("\"stepNumber\":").append(step.getStepNumber()).append(",");
            sb.append("\"stepType\":\"").append(escapeJson(step.getStepType())).append("\",");
            sb.append("\"description\":\"").append(escapeJson(step.getDescription())).append("\"");
            sb.append("}");
        }
        sb.append("],");
        sb.append("\"recommendation\":\"").append(escapeJson(recommendation)).append("\"");
        sb.append("}");
        return sb.toString();
    }

    private String escapeJson(String str) {
        if (str == null) return "";
        return str.replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r");
    }
}
