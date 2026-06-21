/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.resolver;

import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRule;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseCandidate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ConflictResolver {
    private static final Logger logger = LoggerFactory.getLogger(ConflictResolver.class);

    private ResolutionStrategy strategy;
    private Map<String, Double> strategyWeights;
    private double temporalConsistencyWeight;
    private double priorityWeight;
    private double ruleWeightWeight;
    private double pathWeight;

    public enum ResolutionStrategy {
        PRIORITY_FIRST,
        WEIGHT_FIRST,
        TEMPORAL_CONSISTENCY_FIRST,
        COMBINED_SCORE,
        VOTING
    }

    public ConflictResolver() {
        this.strategy = ResolutionStrategy.COMBINED_SCORE;
        this.strategyWeights = new HashMap<>();
        this.temporalConsistencyWeight = 0.35;
        this.priorityWeight = 0.25;
        this.ruleWeightWeight = 0.2;
        this.pathWeight = 0.2;
    }

    public ConflictResolver(ResolutionStrategy strategy) {
        this();
        this.strategy = strategy;
    }

    public List<RootCauseCandidate> resolveConflicts(List<RootCauseCandidate> candidates,
                                                     long targetTimestamp) {
        if (candidates == null || candidates.isEmpty()) {
            return new ArrayList<>();
        }

        List<RootCauseCandidate> resolved = new ArrayList<>(candidates);

        switch (strategy) {
            case PRIORITY_FIRST:
                resolved.sort(Comparator.comparingDouble(this::getPriorityScore).reversed());
                break;
            case WEIGHT_FIRST:
                resolved.sort(Comparator.comparingDouble(this::getRuleWeightScore).reversed());
                break;
            case TEMPORAL_CONSISTENCY_FIRST:
                resolved.sort((c1, c2) -> Double.compare(
                        getTemporalConsistencyScore(c2, targetTimestamp),
                        getTemporalConsistencyScore(c1, targetTimestamp)));
                break;
            case COMBINED_SCORE:
                resolved.sort((c1, c2) -> Double.compare(
                        getCombinedScore(c2, targetTimestamp),
                        getCombinedScore(c1, targetTimestamp)));
                break;
            case VOTING:
                resolved = resolveByVoting(resolved, targetTimestamp);
                break;
        }

        resolved = mergeDuplicateCandidates(resolved);

        for (int i = 0; i < resolved.size(); i++) {
            resolved.get(i).setRank(i + 1);
        }

        logger.debug("Resolved {} candidates using strategy {}", resolved.size(), strategy);
        return resolved;
    }

    private double getPriorityScore(RootCauseCandidate candidate) {
        if (candidate.getMatchedRules().isEmpty()) {
            return 0.0;
        }
        double totalPriority = 0.0;
        for (CausalRule rule : candidate.getMatchedRules()) {
            totalPriority += rule.getPriority();
        }
        return totalPriority / candidate.getMatchedRules().size();
    }

    private double getRuleWeightScore(RootCauseCandidate candidate) {
        if (candidate.getMatchedRules().isEmpty()) {
            return 0.0;
        }
        double totalWeight = 0.0;
        for (CausalRule rule : candidate.getMatchedRules()) {
            totalWeight += rule.getWeight();
        }
        return totalWeight / candidate.getMatchedRules().size();
    }

    private double getTemporalConsistencyScore(RootCauseCandidate candidate, long targetTimestamp) {
        long timeDelay = candidate.getTimeDelayMs();
        if (timeDelay <= 0) {
            return 1.0;
        }

        double expectedDelay = 0.0;
        if (!candidate.getMatchedRules().isEmpty()) {
            double totalLatency = 0.0;
            for (CausalRule rule : candidate.getMatchedRules()) {
                totalLatency += rule.getExpectedLatencyMs();
            }
            expectedDelay = totalLatency / candidate.getMatchedRules().size();
        }

        if (expectedDelay <= 0) {
            return 1.0;
        }

        double ratio = (double) timeDelay / expectedDelay;
        if (ratio <= 0.5 || ratio >= 2.0) {
            return 0.2;
        } else if (ratio <= 0.8 || ratio >= 1.2) {
            return 0.6;
        } else {
            return 1.0;
        }
    }

    private double getCombinedScore(RootCauseCandidate candidate, long targetTimestamp) {
        double priorityScore = normalizeScore(getPriorityScore(candidate), 10.0);
        double weightScore = normalizeScore(getRuleWeightScore(candidate), 5.0);
        double temporalScore = getTemporalConsistencyScore(candidate, targetTimestamp);
        double pathScore = getPathScore(candidate);

        return priorityWeight * priorityScore
                + ruleWeightWeight * weightScore
                + temporalConsistencyWeight * temporalScore
                + pathWeight * pathScore;
    }

    private double getPathScore(RootCauseCandidate candidate) {
        if (candidate.getCausalPaths().isEmpty()) {
            return 0.5;
        }
        double totalScore = 0.0;
        for (com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph.CausalPath path
                : candidate.getCausalPaths()) {
            double pathScore = path.getTotalWeight() / (path.getLength() + 1);
            totalScore += pathScore;
        }
        return normalizeScore(totalScore / candidate.getCausalPaths().size(), 2.0);
    }

    private double normalizeScore(double score, double maxExpected) {
        return Math.min(1.0, score / maxExpected);
    }

    private List<RootCauseCandidate> resolveByVoting(List<RootCauseCandidate> candidates,
                                                      long targetTimestamp) {
        Map<String, Double> votes = new HashMap<>();
        Map<String, RootCauseCandidate> candidateMap = new HashMap<>();

        for (RootCauseCandidate candidate : candidates) {
            String nodeId = candidate.getRootCauseNode().getId();
            candidateMap.put(nodeId, candidate);

            double priorityVote = getPriorityScore(candidate) * priorityWeight;
            double weightVote = getRuleWeightScore(candidate) * ruleWeightWeight;
            double temporalVote = getTemporalConsistencyScore(candidate, targetTimestamp)
                    * temporalConsistencyWeight;
            double pathVote = getPathScore(candidate) * pathWeight;

            double totalVote = priorityVote + weightVote + temporalVote + pathVote;
            votes.merge(nodeId, totalVote, Double::sum);
        }

        List<RootCauseCandidate> result = new ArrayList<>();
        votes.entrySet().stream()
                .sorted(Map.Entry.<String, Double>comparingByValue().reversed())
                .forEach(entry -> {
                    RootCauseCandidate candidate = candidateMap.get(entry.getKey());
                    candidate.setConfidenceScore(entry.getValue());
                    result.add(candidate);
                });

        return result;
    }

    private List<RootCauseCandidate> mergeDuplicateCandidates(List<RootCauseCandidate> candidates) {
        Map<String, RootCauseCandidate> mergedMap = new HashMap<>();

        for (RootCauseCandidate candidate : candidates) {
            String nodeId = candidate.getRootCauseNode().getId();
            if (mergedMap.containsKey(nodeId)) {
                RootCauseCandidate existing = mergedMap.get(nodeId);

                existing.setConfidenceScore(Math.max(
                        existing.getConfidenceScore(), candidate.getConfidenceScore()));

                for (com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph.CausalPath path
                        : candidate.getCausalPaths()) {
                    if (!existing.getCausalPaths().contains(path)) {
                        existing.addCausalPath(path);
                    }
                }

                for (CausalRule rule : candidate.getMatchedRules()) {
                    if (!existing.getMatchedRules().contains(rule)) {
                        existing.addMatchedRule(rule);
                    }
                }

                existing.setTimeDelayMs(Math.min(
                        existing.getTimeDelayMs(), candidate.getTimeDelayMs()));
            } else {
                mergedMap.put(nodeId, candidate);
            }
        }

        return new ArrayList<>(mergedMap.values());
    }

    public ResolutionStrategy getStrategy() {
        return strategy;
    }

    public void setStrategy(ResolutionStrategy strategy) {
        this.strategy = strategy;
    }

    public double getTemporalConsistencyWeight() {
        return temporalConsistencyWeight;
    }

    public void setTemporalConsistencyWeight(double temporalConsistencyWeight) {
        this.temporalConsistencyWeight = temporalConsistencyWeight;
    }

    public double getPriorityWeight() {
        return priorityWeight;
    }

    public void setPriorityWeight(double priorityWeight) {
        this.priorityWeight = priorityWeight;
    }

    public double getRuleWeightWeight() {
        return ruleWeightWeight;
    }

    public void setRuleWeightWeight(double ruleWeightWeight) {
        this.ruleWeightWeight = ruleWeightWeight;
    }

    public double getPathWeight() {
        return pathWeight;
    }

    public void setPathWeight(double pathWeight) {
        this.pathWeight = pathWeight;
    }
}
