/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.ArrayList;
import java.util.List;

public class RootCauseAnalysisResult {
    private String analysisId;
    private long analysisTimestamp;
    private String targetAnomalyEventId;
    private String targetNodeId;
    private String targetStreamId;
    private List<RootCauseCandidate> candidates;
    private int totalCandidates;
    private String analysisMethod;
    private long graphVersion;
    private long processingTimeMs;

    public RootCauseAnalysisResult() {
        this.candidates = new ArrayList<>();
    }

    public RootCauseAnalysisResult(String analysisId, long analysisTimestamp) {
        this.analysisId = analysisId;
        this.analysisTimestamp = analysisTimestamp;
        this.candidates = new ArrayList<>();
    }

    public void addCandidate(RootCauseCandidate candidate) {
        this.candidates.add(candidate);
        this.totalCandidates = this.candidates.size();
    }

    public void sortCandidatesByConfidence() {
        candidates.sort((c1, c2) -> Double.compare(c2.getConfidenceScore(), c1.getConfidenceScore()));
        for (int i = 0; i < candidates.size(); i++) {
            candidates.get(i).setRank(i + 1);
        }
    }

    public void sortCandidatesByCombinedScore() {
        candidates.sort((c1, c2) -> Double.compare(c2.calculateCombinedScore(), c1.calculateCombinedScore()));
        for (int i = 0; i < candidates.size(); i++) {
            candidates.get(i).setRank(i + 1);
        }
    }

    public List<RootCauseCandidate> getTopNCandidates(int n) {
        if (n >= candidates.size()) {
            return new ArrayList<>(candidates);
        }
        return new ArrayList<>(candidates.subList(0, n));
    }

    public String getAnalysisId() {
        return analysisId;
    }

    public void setAnalysisId(String analysisId) {
        this.analysisId = analysisId;
    }

    public long getAnalysisTimestamp() {
        return analysisTimestamp;
    }

    public void setAnalysisTimestamp(long analysisTimestamp) {
        this.analysisTimestamp = analysisTimestamp;
    }

    public String getTargetAnomalyEventId() {
        return targetAnomalyEventId;
    }

    public void setTargetAnomalyEventId(String targetAnomalyEventId) {
        this.targetAnomalyEventId = targetAnomalyEventId;
    }

    public String getTargetNodeId() {
        return targetNodeId;
    }

    public void setTargetNodeId(String targetNodeId) {
        this.targetNodeId = targetNodeId;
    }

    public String getTargetStreamId() {
        return targetStreamId;
    }

    public void setTargetStreamId(String targetStreamId) {
        this.targetStreamId = targetStreamId;
    }

    public List<RootCauseCandidate> getCandidates() {
        return candidates;
    }

    public void setCandidates(List<RootCauseCandidate> candidates) {
        this.candidates = candidates;
        this.totalCandidates = candidates != null ? candidates.size() : 0;
    }

    public int getTotalCandidates() {
        return totalCandidates;
    }

    public void setTotalCandidates(int totalCandidates) {
        this.totalCandidates = totalCandidates;
    }

    public String getAnalysisMethod() {
        return analysisMethod;
    }

    public void setAnalysisMethod(String analysisMethod) {
        this.analysisMethod = analysisMethod;
    }

    public long getGraphVersion() {
        return graphVersion;
    }

    public void setGraphVersion(long graphVersion) {
        this.graphVersion = graphVersion;
    }

    public long getProcessingTimeMs() {
        return processingTimeMs;
    }

    public void setProcessingTimeMs(long processingTimeMs) {
        this.processingTimeMs = processingTimeMs;
    }

    @Override
    public String toString() {
        return "RootCauseAnalysisResult{" +
                "analysisId='" + analysisId + '\'' +
                ", targetNodeId='" + targetNodeId + '\'' +
                ", totalCandidates=" + totalCandidates +
                '}';
    }
}
