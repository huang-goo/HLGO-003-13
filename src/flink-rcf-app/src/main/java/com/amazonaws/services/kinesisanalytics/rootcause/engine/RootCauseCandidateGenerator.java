/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.engine;

import com.amazonaws.services.kinesisanalytics.rootcause.loader.RuleHotLoader;
import com.amazonaws.services.kinesisanalytics.rootcause.model.AnomalyEvent;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalNode;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRule;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseAnalysisResult;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseCandidate;
import com.amazonaws.services.kinesisanalytics.rootcause.model.StructuredExplanation;
import com.amazonaws.services.kinesisanalytics.rootcause.resolver.ConflictResolver;
import com.amazonaws.services.kinesisanalytics.rootcause.temporal.TemporalCorrelator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public class RootCauseCandidateGenerator {
    private static final Logger logger = LoggerFactory.getLogger(RootCauseCandidateGenerator.class);

    private final RuleHotLoader ruleLoader;
    private final TemporalCorrelator temporalCorrelator;
    private final ConflictResolver conflictResolver;
    private final ExplanationGenerator explanationGenerator;

    private int maxSearchDepth = 5;
    private int maxCandidates = 10;
    private double minConfidenceThreshold = 0.1;

    public RootCauseCandidateGenerator(RuleHotLoader ruleLoader) {
        this.ruleLoader = ruleLoader;
        this.temporalCorrelator = new TemporalCorrelator();
        this.conflictResolver = new ConflictResolver();
        this.explanationGenerator = new ExplanationGenerator();
    }

    public RootCauseAnalysisResult analyze(AnomalyEvent targetAnomaly,
                                           Map<String, AnomalyEvent> relatedAnomalies) {
        long startTime = System.currentTimeMillis();
        String analysisId = UUID.randomUUID().toString();

        CausalRuleGraph graph = ruleLoader.getCurrentGraph();
        if (graph == null) {
            logger.warn("No causal rule graph loaded, returning empty result");
            return createEmptyResult(analysisId, targetAnomaly);
        }

        if (targetAnomaly.getNodeId() == null) {
            targetAnomaly.setNodeId(inferNodeId(targetAnomaly, graph));
        }

        if (relatedAnomalies != null) {
            for (AnomalyEvent event : relatedAnomalies.values()) {
                temporalCorrelator.addAnomalyEvent(event);
            }
        }
        temporalCorrelator.addAnomalyEvent(targetAnomaly);

        List<RootCauseCandidate> candidates = findRootCauseCandidates(
                targetAnomaly, graph, relatedAnomalies);

        candidates = conflictResolver.resolveConflicts(candidates, targetAnomaly.getTimestamp());

        candidates = filterCandidates(candidates);

        for (RootCauseCandidate candidate : candidates) {
            StructuredExplanation explanation = explanationGenerator.generateExplanation(
                    candidate, targetAnomaly, graph);
            candidate.setExplanation(explanation);
        }

        RootCauseAnalysisResult result = new RootCauseAnalysisResult(
                analysisId, System.currentTimeMillis());
        result.setTargetAnomalyEventId(targetAnomaly.getEventId());
        result.setTargetNodeId(targetAnomaly.getNodeId());
        result.setTargetStreamId(targetAnomaly.getStreamId());
        result.setCandidates(candidates);
        result.setTotalCandidates(candidates.size());
        result.setAnalysisMethod("graph_traversal_temporal_correlation");
        result.setGraphVersion(graph.getVersion());
        result.setProcessingTimeMs(System.currentTimeMillis() - startTime);

        logger.info("Root cause analysis completed: {} candidates for anomaly {}",
                candidates.size(), targetAnomaly.getEventId());

        return result;
    }

    private List<RootCauseCandidate> findRootCauseCandidates(
            AnomalyEvent targetAnomaly, CausalRuleGraph graph,
            Map<String, AnomalyEvent> relatedAnomalies) {

        List<RootCauseCandidate> candidates = new ArrayList<>();
        Set<String> visitedNodes = new HashSet<>();
        Map<String, List<CausalRuleGraph.CausalPath>> pathsToNode = new HashMap<>();

        String targetNodeId = targetAnomaly.getNodeId();
        if (targetNodeId == null || !graph.getNodes().containsKey(targetNodeId)) {
            logger.warn("Target node {} not found in graph", targetNodeId);
            return candidates;
        }

        List<CausalRuleGraph.CausalPath> initialPath = new ArrayList<>();
        pathsToNode.put(targetNodeId, initialPath);

        backwardSearch(targetNodeId, 0, new ArrayList<>(), new HashSet<>(),
                graph, candidates, targetAnomaly, relatedAnomalies, visitedNodes, pathsToNode);

        for (RootCauseCandidate candidate : candidates) {
            double confidence = calculateConfidence(candidate, targetAnomaly, relatedAnomalies, graph);
            candidate.setConfidenceScore(confidence);
        }

        return candidates;
    }

    private void backwardSearch(String currentNodeId, int depth,
                                List<CausalEdge> currentPathEdges,
                                Set<String> visitedInPath,
                                CausalRuleGraph graph,
                                List<RootCauseCandidate> candidates,
                                AnomalyEvent targetAnomaly,
                                Map<String, AnomalyEvent> relatedAnomalies,
                                Set<String> visitedNodes,
                                Map<String, List<CausalRuleGraph.CausalPath>> pathsToNode) {

        if (depth >= maxSearchDepth) {
            return;
        }

        visitedInPath.add(currentNodeId);
        visitedNodes.add(currentNodeId);

        List<CausalEdge> incomingEdges = graph.getIncomingEdges(currentNodeId);

        if (incomingEdges.isEmpty() && depth > 0) {
            addRootCandidate(currentNodeId, currentPathEdges, graph, candidates, targetAnomaly);
            return;
        }

        for (CausalEdge edge : incomingEdges) {
            String sourceNodeId = edge.getSourceNodeId();

            if (visitedInPath.contains(sourceNodeId)) {
                continue;
            }

            List<CausalEdge> newPathEdges = new ArrayList<>(currentPathEdges);
            newPathEdges.add(edge);

            if (isPotentialRootCause(sourceNodeId, edge, relatedAnomalies, targetAnomaly, graph)) {
                addRootCandidate(sourceNodeId, newPathEdges, graph, candidates, targetAnomaly);
            }

            backwardSearch(sourceNodeId, depth + 1, newPathEdges,
                    new HashSet<>(visitedInPath), graph, candidates,
                    targetAnomaly, relatedAnomalies, visitedNodes, pathsToNode);
        }
    }

    private boolean isPotentialRootCause(String nodeId, CausalEdge incomingEdge,
                                         Map<String, AnomalyEvent> relatedAnomalies,
                                         AnomalyEvent targetAnomaly,
                                         CausalRuleGraph graph) {
        if (relatedAnomalies != null && relatedAnomalies.containsKey(nodeId)) {
            AnomalyEvent causeEvent = relatedAnomalies.get(nodeId);
            long timeDiff = targetAnomaly.getTimestamp() - causeEvent.getTimestamp();
            if (timeDiff > 0 && timeDiff <= incomingEdge.getMaxDelayMs()) {
                return true;
            }
        }

        CausalNode node = graph.getNode(nodeId);
        if (node != null && node.getType() == CausalNode.NodeType.COMPONENT) {
            return true;
        }

        return false;
    }

    private void addRootCandidate(String nodeId, List<CausalEdge> pathEdges,
                                  CausalRuleGraph graph,
                                  List<RootCauseCandidate> candidates,
                                  AnomalyEvent targetAnomaly) {
        CausalNode rootNode = graph.getNode(nodeId);
        if (rootNode == null) {
            return;
        }

        RootCauseCandidate existing = null;
        for (RootCauseCandidate candidate : candidates) {
            if (candidate.getRootCauseNode().getId().equals(nodeId)) {
                existing = candidate;
                break;
            }
        }

        CausalRuleGraph.CausalPath causalPath = buildCausalPath(nodeId, pathEdges, graph);
        List<CausalRule> matchedRules = findMatchedRules(pathEdges, graph);

        if (existing != null) {
            existing.addCausalPath(causalPath);
            for (CausalRule rule : matchedRules) {
                if (!existing.getMatchedRules().contains(rule)) {
                    existing.addMatchedRule(rule);
                }
            }
        } else {
            RootCauseCandidate candidate = new RootCauseCandidate(
                    "candidate-" + UUID.randomUUID().toString().substring(0, 8), rootNode);
            candidate.setTargetAnomalyEventId(targetAnomaly.getEventId());
            candidate.addCausalPath(causalPath);
            candidate.setMatchedRules(matchedRules);

            if (!pathEdges.isEmpty()) {
                long totalDelay = 0;
                for (CausalEdge edge : pathEdges) {
                    totalDelay += edge.getExpectedDelayMs();
                }
                candidate.setTimeDelayMs(totalDelay);
            }

            candidates.add(candidate);
        }
    }

    private CausalRuleGraph.CausalPath buildCausalPath(String rootNodeId,
                                                       List<CausalEdge> pathEdges,
                                                       CausalRuleGraph graph) {
        CausalRuleGraph.CausalPath path = new CausalRuleGraph.CausalPath();

        path.addNode(graph.getNode(rootNodeId));
        for (int i = pathEdges.size() - 1; i >= 0; i--) {
            CausalEdge edge = pathEdges.get(i);
            path.addEdge(edge);
            path.addNode(graph.getNode(edge.getTargetNodeId()));
        }

        return path;
    }

    private List<CausalRule> findMatchedRules(List<CausalEdge> pathEdges, CausalRuleGraph graph) {
        List<CausalRule> rules = new ArrayList<>();
        for (CausalEdge edge : pathEdges) {
            List<CausalRule> edgeRules = graph.getRulesForEdge(
                    edge.getSourceNodeId(), edge.getTargetNodeId());
            rules.addAll(edgeRules);
        }
        return rules;
    }

    private double calculateConfidence(RootCauseCandidate candidate,
                                       AnomalyEvent targetAnomaly,
                                       Map<String, AnomalyEvent> relatedAnomalies,
                                       CausalRuleGraph graph) {
        if (candidate.getCausalPaths().isEmpty()) {
            return 0.0;
        }

        double pathQualityScore = 0.0;
        for (CausalRuleGraph.CausalPath path : candidate.getCausalPaths()) {
            double pathScore = 0.0;
            if (path.getLength() > 0) {
                pathScore = path.getTotalWeight() / (path.getLength() * 2.0);
            }
            pathQualityScore += pathScore;
        }
        pathQualityScore = pathQualityScore / candidate.getCausalPaths().size();
        pathQualityScore = Math.min(1.0, pathQualityScore);

        double ruleSupportScore = 0.0;
        if (!candidate.getMatchedRules().isEmpty()) {
            double totalPriorityWeight = 0.0;
            for (CausalRule rule : candidate.getMatchedRules()) {
                totalPriorityWeight += rule.getPriority() * rule.getWeight() / 10.0;
            }
            ruleSupportScore = Math.min(1.0, totalPriorityWeight / candidate.getMatchedRules().size());
        }

        double anomalySupportScore = 0.0;
        String rootNodeId = candidate.getRootCauseNode().getId();
        if (relatedAnomalies != null && relatedAnomalies.containsKey(rootNodeId)) {
            AnomalyEvent rootAnomaly = relatedAnomalies.get(rootNodeId);
            double severityRatio = rootAnomaly.getAnomalyScore() /
                    Math.max(targetAnomaly.getAnomalyScore(), 0.001);
            anomalySupportScore = Math.min(1.0, severityRatio);
        }

        double temporalScore = 0.5;
        if (relatedAnomalies != null && !relatedAnomalies.isEmpty()) {
            double maxTemporalScore = 0.0;
            for (AnomalyEvent relatedEvent : relatedAnomalies.values()) {
                if (relatedEvent.getStreamId() != null && targetAnomaly.getStreamId() != null) {
                    String flowKey = relatedEvent.getStreamId() + "->" + targetAnomaly.getStreamId();
                    if (temporalCorrelator.isValidFlowDirection(
                            relatedEvent.getStreamId(), targetAnomaly.getStreamId())) {
                        long actualDelay = targetAnomaly.getTimestamp() - relatedEvent.getTimestamp();
                        long expectedDelay = temporalCorrelator.getExpectedDelayMs(flowKey);
                        long tolerance = 300000L;
                        if (actualDelay > 0) {
                            double score = calculateTemporalMatchScore(
                                    actualDelay, expectedDelay, tolerance);
                            maxTemporalScore = Math.max(maxTemporalScore, score);
                        }
                    }
                }
            }
            temporalScore = maxTemporalScore > 0 ? maxTemporalScore : 0.5;
        }

        double confidence = 0.3 * pathQualityScore
                + 0.25 * ruleSupportScore
                + 0.25 * anomalySupportScore
                + 0.2 * temporalScore;

        return Math.min(1.0, Math.max(0.0, confidence));
    }

    private double calculateTemporalMatchScore(long actualDelay, long expectedDelay, long tolerance) {
        if (expectedDelay <= 0) {
            return actualDelay > 0 ? 0.5 : 0.0;
        }

        long diff = Math.abs(actualDelay - expectedDelay);

        if (diff <= tolerance * 0.2) {
            return 1.0;
        } else if (diff <= tolerance * 0.5) {
            return 0.8;
        } else if (diff <= tolerance) {
            return 0.5;
        } else if (diff <= tolerance * 2) {
            return 0.2;
        } else {
            return 0.0;
        }
    }

    private List<RootCauseCandidate> filterCandidates(List<RootCauseCandidate> candidates) {
        List<RootCauseCandidate> filtered = new ArrayList<>();

        for (RootCauseCandidate candidate : candidates) {
            if (candidate.getConfidenceScore() >= minConfidenceThreshold) {
                filtered.add(candidate);
            }
        }

        filtered.sort((c1, c2) -> Double.compare(c2.getConfidenceScore(), c1.getConfidenceScore()));

        if (filtered.size() > maxCandidates) {
            filtered = filtered.subList(0, maxCandidates);
        }

        for (int i = 0; i < filtered.size(); i++) {
            filtered.get(i).setRank(i + 1);
        }

        return filtered;
    }

    private String inferNodeId(AnomalyEvent anomaly, CausalRuleGraph graph) {
        if (anomaly.getMetricName() != null) {
            for (CausalNode node : graph.getNodes().values()) {
                if (anomaly.getMetricName().equals(node.getName()) ||
                        anomaly.getMetricName().equals(node.getAttribute("metricName"))) {
                    return node.getId();
                }
            }
        }

        if (anomaly.getStreamId() != null) {
            for (CausalNode node : graph.getNodes().values()) {
                if (anomaly.getStreamId().equals(node.getStreamId()) &&
                        node.getType() == CausalNode.NodeType.ANOMALY) {
                    return node.getId();
                }
            }
        }

        return null;
    }

    private RootCauseAnalysisResult createEmptyResult(String analysisId, AnomalyEvent targetAnomaly) {
        RootCauseAnalysisResult result = new RootCauseAnalysisResult(analysisId, System.currentTimeMillis());
        result.setTargetAnomalyEventId(targetAnomaly.getEventId());
        result.setTargetNodeId(targetAnomaly.getNodeId());
        result.setTargetStreamId(targetAnomaly.getStreamId());
        result.setCandidates(new ArrayList<>());
        result.setTotalCandidates(0);
        result.setAnalysisMethod("graph_traversal_temporal_correlation");
        result.setProcessingTimeMs(0);
        return result;
    }

    public TemporalCorrelator getTemporalCorrelator() {
        return temporalCorrelator;
    }

    public ConflictResolver getConflictResolver() {
        return conflictResolver;
    }

    public int getMaxSearchDepth() {
        return maxSearchDepth;
    }

    public void setMaxSearchDepth(int maxSearchDepth) {
        this.maxSearchDepth = maxSearchDepth;
    }

    public int getMaxCandidates() {
        return maxCandidates;
    }

    public void setMaxCandidates(int maxCandidates) {
        this.maxCandidates = maxCandidates;
    }

    public double getMinConfidenceThreshold() {
        return minConfidenceThreshold;
    }

    public void setMinConfidenceThreshold(double minConfidenceThreshold) {
        this.minConfidenceThreshold = minConfidenceThreshold;
    }
}
