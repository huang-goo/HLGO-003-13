/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.ArrayList;
import java.util.List;

public class RootCauseCandidate {
    private String candidateId;
    private CausalNode rootCauseNode;
    private double confidenceScore;
    private double severityScore;
    private int rank;
    private List<CausalRuleGraph.CausalPath> causalPaths;
    private List<CausalRule> matchedRules;
    private long timeDelayMs;
    private StructuredExplanation explanation;
    private String targetAnomalyEventId;

    public RootCauseCandidate() {
        this.causalPaths = new ArrayList<>();
        this.matchedRules = new ArrayList<>();
    }

    public RootCauseCandidate(String candidateId, CausalNode rootCauseNode) {
        this.candidateId = candidateId;
        this.rootCauseNode = rootCauseNode;
        this.causalPaths = new ArrayList<>();
        this.matchedRules = new ArrayList<>();
    }

    public double calculateCombinedScore() {
        double pathScore = 0.0;
        if (!causalPaths.isEmpty()) {
            for (CausalRuleGraph.CausalPath path : causalPaths) {
                pathScore += path.getTotalWeight() / (path.getLength() + 1);
            }
            pathScore = pathScore / causalPaths.size();
        }

        double ruleScore = 0.0;
        if (!matchedRules.isEmpty()) {
            for (CausalRule rule : matchedRules) {
                ruleScore += rule.getWeight() * rule.getPriority();
            }
            ruleScore = ruleScore / (matchedRules.size() * 10.0);
        }

        return 0.6 * confidenceScore + 0.3 * pathScore + 0.1 * ruleScore;
    }

    public String getCandidateId() {
        return candidateId;
    }

    public void setCandidateId(String candidateId) {
        this.candidateId = candidateId;
    }

    public CausalNode getRootCauseNode() {
        return rootCauseNode;
    }

    public void setRootCauseNode(CausalNode rootCauseNode) {
        this.rootCauseNode = rootCauseNode;
    }

    public double getConfidenceScore() {
        return confidenceScore;
    }

    public void setConfidenceScore(double confidenceScore) {
        this.confidenceScore = confidenceScore;
    }

    public double getSeverityScore() {
        return severityScore;
    }

    public void setSeverityScore(double severityScore) {
        this.severityScore = severityScore;
    }

    public int getRank() {
        return rank;
    }

    public void setRank(int rank) {
        this.rank = rank;
    }

    public List<CausalRuleGraph.CausalPath> getCausalPaths() {
        return causalPaths;
    }

    public void setCausalPaths(List<CausalRuleGraph.CausalPath> causalPaths) {
        this.causalPaths = causalPaths;
    }

    public void addCausalPath(CausalRuleGraph.CausalPath path) {
        this.causalPaths.add(path);
    }

    public List<CausalRule> getMatchedRules() {
        return matchedRules;
    }

    public void setMatchedRules(List<CausalRule> matchedRules) {
        this.matchedRules = matchedRules;
    }

    public void addMatchedRule(CausalRule rule) {
        this.matchedRules.add(rule);
    }

    public long getTimeDelayMs() {
        return timeDelayMs;
    }

    public void setTimeDelayMs(long timeDelayMs) {
        this.timeDelayMs = timeDelayMs;
    }

    public StructuredExplanation getExplanation() {
        return explanation;
    }

    public void setExplanation(StructuredExplanation explanation) {
        this.explanation = explanation;
    }

    public String getTargetAnomalyEventId() {
        return targetAnomalyEventId;
    }

    public void setTargetAnomalyEventId(String targetAnomalyEventId) {
        this.targetAnomalyEventId = targetAnomalyEventId;
    }

    @Override
    public String toString() {
        return "RootCauseCandidate{" +
                "candidateId='" + candidateId + '\'' +
                ", rootCauseNode=" + rootCauseNode +
                ", confidenceScore=" + confidenceScore +
                ", rank=" + rank +
                '}';
    }
}
