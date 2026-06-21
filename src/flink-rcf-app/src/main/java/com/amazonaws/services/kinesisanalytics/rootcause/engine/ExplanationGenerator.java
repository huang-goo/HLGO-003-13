/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.engine;

import com.amazonaws.services.kinesisanalytics.rootcause.model.AnomalyEvent;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalNode;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRule;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseCandidate;
import com.amazonaws.services.kinesisanalytics.rootcause.model.StructuredExplanation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class ExplanationGenerator {
    private static final Logger logger = LoggerFactory.getLogger(ExplanationGenerator.class);

    public StructuredExplanation generateExplanation(RootCauseCandidate candidate,
                                                     AnomalyEvent targetAnomaly,
                                                     CausalRuleGraph graph) {
        StructuredExplanation explanation = new StructuredExplanation();

        CausalNode rootNode = candidate.getRootCauseNode();
        explanation.setSummary(generateSummary(candidate, targetAnomaly, rootNode));
        explanation.setDetailedDescription(generateDetailedDescription(candidate, targetAnomaly, graph));
        explanation.setConfidenceLevel(candidate.getConfidenceScore());
        explanation.setRecommendation(generateRecommendation(candidate, rootNode));

        int stepNum = 1;

        StructuredExplanation.ExplanationStep detectionStep = new StructuredExplanation.ExplanationStep();
        detectionStep.setStepNumber(stepNum++);
        detectionStep.setStepType("ANOMALY_DETECTION");
        detectionStep.setDescription("检测到目标异常事件");
        detectionStep.addDetail("anomalyEventId", targetAnomaly.getEventId());
        detectionStep.addDetail("metricName", targetAnomaly.getMetricName() != null ? targetAnomaly.getMetricName() : "unknown");
        detectionStep.addDetail("anomalyScore", String.format("%.4f", targetAnomaly.getAnomalyScore()));
        detectionStep.addDetail("severity", targetAnomaly.getSeverity() != null ? targetAnomaly.getSeverity().name() : "UNKNOWN");
        detectionStep.setConfidence(1.0);
        explanation.addReasoningStep(detectionStep);

        StructuredExplanation.ExplanationStep graphStep = new StructuredExplanation.ExplanationStep();
        graphStep.setStepNumber(stepNum++);
        graphStep.setStepType("GRAPH_TRAVERSAL");
        graphStep.setDescription("在因果规则图中反向搜索根因节点");
        graphStep.addDetail("rootCauseNodeId", rootNode.getId());
        graphStep.addDetail("rootCauseNodeName", rootNode.getName());
        graphStep.addDetail("nodeType", rootNode.getType() != null ? rootNode.getType().name() : "UNKNOWN");
        graphStep.addDetail("searchDepth", String.valueOf(candidate.getCausalPaths().size()));
        graphStep.setConfidence(candidate.getConfidenceScore() * 0.8);
        explanation.addReasoningStep(graphStep);

        if (candidate.getCausalPaths() != null && !candidate.getCausalPaths().isEmpty()) {
            StructuredExplanation.ExplanationStep pathStep = new StructuredExplanation.ExplanationStep();
            pathStep.setStepNumber(stepNum++);
            pathStep.setStepType("CAUSAL_PATH_ANALYSIS");
            pathStep.setDescription("分析因果传播路径");
            pathStep.addDetail("pathCount", String.valueOf(candidate.getCausalPaths().size()));
            pathStep.addDetail("shortestPathLength", String.valueOf(getShortestPathLength(candidate)));
            pathStep.setConfidence(candidate.getConfidenceScore() * 0.7);
            explanation.addReasoningStep(pathStep);
        }

        if (candidate.getMatchedRules() != null && !candidate.getMatchedRules().isEmpty()) {
            StructuredExplanation.ExplanationStep ruleStep = new StructuredExplanation.ExplanationStep();
            ruleStep.setStepNumber(stepNum++);
            ruleStep.setStepType("RULE_MATCHING");
            ruleStep.setDescription("匹配的因果规则");
            ruleStep.addDetail("matchedRuleCount", String.valueOf(candidate.getMatchedRules().size()));
            StringBuilder ruleNames = new StringBuilder();
            for (CausalRule rule : candidate.getMatchedRules()) {
                if (ruleNames.length() > 0) ruleNames.append(", ");
                ruleNames.append(rule.getRuleName());
            }
            ruleStep.addDetail("matchedRules", ruleNames.toString());
            ruleStep.setConfidence(calculateRuleConfidence(candidate));
            explanation.addReasoningStep(ruleStep);
        }

        if (candidate.getTimeDelayMs() > 0) {
            StructuredExplanation.ExplanationStep temporalStep = new StructuredExplanation.ExplanationStep();
            temporalStep.setStepNumber(stepNum++);
            temporalStep.setStepType("TEMPORAL_ANALYSIS");
            temporalStep.setDescription("时序一致性验证");
            temporalStep.addDetail("timeDelayMs", String.valueOf(candidate.getTimeDelayMs()));
            temporalStep.addDetail("timeDelayFormatted", formatDuration(candidate.getTimeDelayMs()));
            temporalStep.setConfidence(0.6);
            explanation.addReasoningStep(temporalStep);
        }

        explanation.addEvidence("confidenceScore", String.format("%.4f", candidate.getConfidenceScore()));
        explanation.addEvidence("combinedScore", String.format("%.4f", candidate.calculateCombinedScore()));
        explanation.addEvidence("pathCount", String.valueOf(candidate.getCausalPaths().size()));
        explanation.addEvidence("matchedRuleCount", String.valueOf(candidate.getMatchedRules().size()));
        explanation.addEvidence("rootCauseNode", rootNode.getName());

        if (targetAnomaly.getStreamId() != null) {
            explanation.addAffectedComponent(targetAnomaly.getStreamId());
        }
        if (rootNode.getStreamId() != null && !rootNode.getStreamId().equals(targetAnomaly.getStreamId())) {
            explanation.addAffectedComponent(rootNode.getStreamId());
        }

        return explanation;
    }

    private String generateSummary(RootCauseCandidate candidate, AnomalyEvent targetAnomaly, CausalNode rootNode) {
        String metricName = targetAnomaly.getMetricName() != null ? targetAnomaly.getMetricName() : "目标指标";
        return String.format("检测到 %s 异常，置信度 %.1f%%，最可能根因为 %s",
                metricName,
                candidate.getConfidenceScore() * 100,
                rootNode.getName());
    }

    private String generateDetailedDescription(RootCauseCandidate candidate,
                                                AnomalyEvent targetAnomaly,
                                                CausalRuleGraph graph) {
        StringBuilder sb = new StringBuilder();
        CausalNode rootNode = candidate.getRootCauseNode();

        sb.append("针对异常事件 ").append(targetAnomaly.getEventId());
        if (targetAnomaly.getMetricName() != null) {
            sb.append("（").append(targetAnomaly.getMetricName()).append(")");
        }
        sb.append("，通过因果规则图分析，");
        sb.append("发现 ").append(candidate.getCausalPaths().size()).append(" 条可能的因果路径，");
        sb.append("匹配到 ").append(candidate.getMatchedRules().size()).append(" 条因果规则。\n\n");

        sb.append("根因节点: ").append(rootNode.getName());
        if (rootNode.getStreamId() != null) {
            sb.append("（位于 ").append(rootNode.getStreamId()).append(")");
        }
        sb.append("\n");

        if (!candidate.getCausalPaths().isEmpty()) {
            sb.append("\n主要因果路径:\n");
            int pathNum = 1;
            for (CausalRuleGraph.CausalPath path : candidate.getCausalPaths()) {
                sb.append("  路径 ").append(pathNum++).append(": ");
                for (int i = 0; i < path.getNodes().size(); i++) {
                    if (i > 0) sb.append(" -> ");
                    sb.append(path.getNodes().get(i).getName());
                }
                sb.append(" (权重: ").append(String.format("%.2f", path.getTotalWeight())).append(")\n");
                if (pathNum > 3) break;
            }
        }

        return sb.toString();
    }

    private String generateRecommendation(RootCauseCandidate candidate, CausalNode rootNode) {
        StringBuilder sb = new StringBuilder();

        sb.append("建议优先检查 ");
        sb.append(rootNode.getName());

        if (rootNode.getType() == CausalNode.NodeType.COMPONENT) {
            sb.append(" 组件的运行状态");
        } else if (rootNode.getType() == CausalNode.NodeType.METRIC) {
            sb.append(" 相关指标");
        } else {
            sb.append(" 相关因素");
        }

        if (rootNode.getStreamId() != null) {
            sb.append("，重点关注 ").append(rootNode.getStreamId()).append(" 数据流");
        }

        sb.append("。");

        double confidence = candidate.getConfidenceScore();
        if (confidence >= 0.7) {
            sb.append(" 该根因置信度较高，建议立即介入排查。");
        } else if (confidence >= 0.4) {
            sb.append(" 该根因存在一定可能性，建议结合其他指标综合判断。");
        } else {
            sb.append(" 该根因置信度较低，建议作为参考继续观察。");
        }

        return sb.toString();
    }

    private int getShortestPathLength(RootCauseCandidate candidate) {
        int shortest = Integer.MAX_VALUE;
        for (CausalRuleGraph.CausalPath path : candidate.getCausalPaths()) {
            shortest = Math.min(shortest, path.getLength());
        }
        return shortest == Integer.MAX_VALUE ? 0 : shortest;
    }

    private double calculateRuleConfidence(RootCauseCandidate candidate) {
        if (candidate.getMatchedRules().isEmpty()) {
            return 0.0;
        }
        double totalPriority = 0.0;
        double totalWeight = 0.0;
        for (CausalRule rule : candidate.getMatchedRules()) {
            totalPriority += rule.getPriority();
            totalWeight += rule.getWeight();
        }
        double avgPriority = totalPriority / candidate.getMatchedRules().size() / 10.0;
        double avgWeight = totalWeight / candidate.getMatchedRules().size() / 5.0;
        return Math.min(1.0, (avgPriority + avgWeight) / 2.0);
    }

    private String formatDuration(long millis) {
        if (millis < 1000) {
            return millis + " 毫秒";
        } else if (millis < 60000) {
            return String.format("%.1f 秒", millis / 1000.0);
        } else if (millis < 3600000) {
            return String.format("%.1f 分钟", millis / 60000.0);
        } else {
            return String.format("%.2f 小时", millis / 3600000.0);
        }
    }
}
