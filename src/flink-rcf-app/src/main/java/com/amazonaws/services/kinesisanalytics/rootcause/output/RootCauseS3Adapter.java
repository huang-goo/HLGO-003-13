/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.output;

import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRule;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseAnalysisResult;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseCandidate;
import com.amazonaws.services.kinesisanalytics.rootcause.model.StructuredExplanation;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class RootCauseS3Adapter {
    private static final Logger logger = LoggerFactory.getLogger(RootCauseS3Adapter.class);
    private static final Gson gson = new GsonBuilder().setPrettyPrinting().create();

    public static String toJsonString(RootCauseAnalysisResult result) {
        if (result == null) {
            return "{}";
        }

        Map<String, Object> resultMap = new HashMap<>();
        resultMap.put("analysisId", result.getAnalysisId());
        resultMap.put("analysisTimestamp", result.getAnalysisTimestamp());
        resultMap.put("targetAnomalyEventId", result.getTargetAnomalyEventId());
        resultMap.put("targetNodeId", result.getTargetNodeId());
        resultMap.put("targetStreamId", result.getTargetStreamId());
        resultMap.put("totalCandidates", result.getTotalCandidates());
        resultMap.put("analysisMethod", result.getAnalysisMethod());
        resultMap.put("graphVersion", result.getGraphVersion());
        resultMap.put("processingTimeMs", result.getProcessingTimeMs());

        List<Map<String, Object>> candidatesList = new ArrayList<>();
        if (result.getCandidates() != null) {
            for (RootCauseCandidate candidate : result.getCandidates()) {
                candidatesList.add(candidateToMap(candidate));
            }
        }
        resultMap.put("candidates", candidatesList);

        return gson.toJson(resultMap);
    }

    private static Map<String, Object> candidateToMap(RootCauseCandidate candidate) {
        Map<String, Object> candidateMap = new HashMap<>();
        candidateMap.put("candidateId", candidate.getCandidateId());
        candidateMap.put("rank", candidate.getRank());
        candidateMap.put("confidenceScore", candidate.getConfidenceScore());
        candidateMap.put("combinedScore", candidate.calculateCombinedScore());
        candidateMap.put("severityScore", candidate.getSeverityScore());
        candidateMap.put("timeDelayMs", candidate.getTimeDelayMs());
        candidateMap.put("targetAnomalyEventId", candidate.getTargetAnomalyEventId());

        if (candidate.getRootCauseNode() != null) {
            Map<String, Object> nodeMap = new HashMap<>();
            nodeMap.put("id", candidate.getRootCauseNode().getId());
            nodeMap.put("name", candidate.getRootCauseNode().getName());
            nodeMap.put("streamId", candidate.getRootCauseNode().getStreamId());
            nodeMap.put("type", candidate.getRootCauseNode().getType() != null ?
                    candidate.getRootCauseNode().getType().name() : null);
            nodeMap.put("attributes", candidate.getRootCauseNode().getAttributes());
            candidateMap.put("rootCauseNode", nodeMap);
        }

        List<Map<String, Object>> pathsList = new ArrayList<>();
        if (candidate.getCausalPaths() != null) {
            for (CausalRuleGraph.CausalPath path : candidate.getCausalPaths()) {
                pathsList.add(pathToMap(path));
            }
        }
        candidateMap.put("causalPaths", pathsList);

        List<Map<String, Object>> rulesList = new ArrayList<>();
        if (candidate.getMatchedRules() != null) {
            for (CausalRule rule : candidate.getMatchedRules()) {
                rulesList.add(ruleToMap(rule));
            }
        }
        candidateMap.put("matchedRules", rulesList);

        if (candidate.getExplanation() != null) {
            candidateMap.put("explanation", explanationToMap(candidate.getExplanation()));
        }

        return candidateMap;
    }

    private static Map<String, Object> pathToMap(CausalRuleGraph.CausalPath path) {
        Map<String, Object> pathMap = new HashMap<>();
        pathMap.put("totalWeight", path.getTotalWeight());
        pathMap.put("length", path.getLength());

        List<String> nodeIds = new ArrayList<>();
        if (path.getNodes() != null) {
            for (com.amazonaws.services.kinesisanalytics.rootcause.model.CausalNode node : path.getNodes()) {
                nodeIds.add(node.getId());
            }
        }
        pathMap.put("nodeIds", nodeIds);

        return pathMap;
    }

    private static Map<String, Object> ruleToMap(CausalRule rule) {
        Map<String, Object> ruleMap = new HashMap<>();
        ruleMap.put("ruleId", rule.getRuleId());
        ruleMap.put("ruleName", rule.getRuleName());
        ruleMap.put("description", rule.getDescription());
        ruleMap.put("priority", rule.getPriority());
        ruleMap.put("weight", rule.getWeight());
        ruleMap.put("ruleType", rule.getRuleType() != null ? rule.getRuleType().name() : null);
        ruleMap.put("sourceNodeId", rule.getSourceNodeId());
        ruleMap.put("targetNodeId", rule.getTargetNodeId());
        ruleMap.put("expectedLatencyMs", rule.getExpectedLatencyMs());
        ruleMap.put("version", rule.getVersion());
        ruleMap.put("enabled", rule.isEnabled());
        return ruleMap;
    }

    private static Map<String, Object> explanationToMap(StructuredExplanation explanation) {
        Map<String, Object> expMap = new HashMap<>();
        expMap.put("summary", explanation.getSummary());
        expMap.put("detailedDescription", explanation.getDetailedDescription());
        expMap.put("confidenceLevel", explanation.getConfidenceLevel());
        expMap.put("recommendation", explanation.getRecommendation());
        expMap.put("evidence", explanation.getEvidence());
        expMap.put("affectedComponents", explanation.getAffectedComponents());

        List<Map<String, Object>> stepsList = new ArrayList<>();
        if (explanation.getReasoningSteps() != null) {
            for (StructuredExplanation.ExplanationStep step : explanation.getReasoningSteps()) {
                Map<String, Object> stepMap = new HashMap<>();
                stepMap.put("stepNumber", step.getStepNumber());
                stepMap.put("stepType", step.getStepType());
                stepMap.put("description", step.getDescription());
                stepMap.put("details", step.getDetails());
                stepMap.put("confidence", step.getConfidence());
                stepsList.add(stepMap);
            }
        }
        expMap.put("reasoningSteps", stepsList);

        return expMap;
    }

    public static String generateS3Key(RootCauseAnalysisResult result) {
        if (result == null) {
            return "unknown/unknown.json";
        }

        long timestamp = result.getAnalysisTimestamp();
        java.time.Instant instant = java.time.Instant.ofEpochMilli(timestamp);
        java.time.ZonedDateTime zdt = java.time.ZonedDateTime.ofInstant(
                instant, java.time.ZoneOffset.UTC);

        String datePart = String.format("%04d/%02d/%02d/%02d",
                zdt.getYear(), zdt.getMonthValue(), zdt.getDayOfMonth(), zdt.getHour());

        String streamPart = result.getTargetStreamId() != null ?
                result.getTargetStreamId() : "unknown";

        return String.format("root-cause/%s/%s/%s.json",
                streamPart, datePart, result.getAnalysisId());
    }
}
