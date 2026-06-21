/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.output;

import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseAnalysisResult;
import com.amazonaws.services.kinesisanalytics.rootcause.model.RootCauseCandidate;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

public class RootCauseTimestreamAdapter {
    private static final Logger logger = LoggerFactory.getLogger(RootCauseTimestreamAdapter.class);

    public static List<TimestreamPoint> toTimestreamPoints(RootCauseAnalysisResult result) {
        List<TimestreamPoint> points = new ArrayList<>();

        if (result == null) {
            return points;
        }

        TimestreamPoint basePoint = new TimestreamPoint();
        basePoint.setTime(result.getAnalysisTimestamp());
        basePoint.setTimeUnit("MILLISECONDS");
        basePoint.addDimension("analysisId", result.getAnalysisId());
        basePoint.addDimension("targetAnomalyEventId",
                result.getTargetAnomalyEventId() != null ? result.getTargetAnomalyEventId() : "unknown");
        basePoint.addDimension("targetNodeId",
                result.getTargetNodeId() != null ? result.getTargetNodeId() : "unknown");
        basePoint.addDimension("targetStreamId",
                result.getTargetStreamId() != null ? result.getTargetStreamId() : "unknown");
        basePoint.addDimension("analysisMethod",
                result.getAnalysisMethod() != null ? result.getAnalysisMethod() : "unknown");
        basePoint.addDimension("graphVersion", String.valueOf(result.getGraphVersion()));

        points.add(new TimestreamPoint(basePoint, "totalCandidates",
                String.valueOf(result.getTotalCandidates()), MeasureValueType.BIGINT));

        points.add(new TimestreamPoint(basePoint, "processingTimeMs",
                String.valueOf(result.getProcessingTimeMs()), MeasureValueType.BIGINT));

        if (result.getCandidates() != null) {
            int rank = 1;
            for (RootCauseCandidate candidate : result.getCandidates()) {
                if (candidate.getRootCauseNode() != null) {
                    TimestreamPoint candidatePoint = new TimestreamPoint(basePoint);
                    candidatePoint.addDimension("candidateId", candidate.getCandidateId());
                    candidatePoint.addDimension("rootCauseNodeId", candidate.getRootCauseNode().getId());
                    candidatePoint.addDimension("rootCauseNodeName", candidate.getRootCauseNode().getName());
                    candidatePoint.addDimension("rank", String.valueOf(rank));

                    if (candidate.getRootCauseNode().getStreamId() != null) {
                        candidatePoint.addDimension("rootCauseStreamId",
                                candidate.getRootCauseNode().getStreamId());
                    }

                    points.add(new TimestreamPoint(candidatePoint, "confidenceScore",
                            String.valueOf(candidate.getConfidenceScore()), MeasureValueType.DOUBLE));

                    points.add(new TimestreamPoint(candidatePoint, "combinedScore",
                            String.valueOf(candidate.calculateCombinedScore()), MeasureValueType.DOUBLE));

                    points.add(new TimestreamPoint(candidatePoint, "severityScore",
                            String.valueOf(candidate.getSeverityScore()), MeasureValueType.DOUBLE));

                    points.add(new TimestreamPoint(candidatePoint, "pathCount",
                            String.valueOf(candidate.getCausalPaths().size()), MeasureValueType.BIGINT));

                    points.add(new TimestreamPoint(candidatePoint, "matchedRuleCount",
                            String.valueOf(candidate.getMatchedRules().size()), MeasureValueType.BIGINT));

                    points.add(new TimestreamPoint(candidatePoint, "timeDelayMs",
                            String.valueOf(candidate.getTimeDelayMs()), MeasureValueType.BIGINT));

                    if (candidate.getExplanation() != null) {
                        points.add(new TimestreamPoint(candidatePoint, "explanationSummary",
                                truncateString(candidate.getExplanation().getSummary(), 1024),
                                MeasureValueType.VARCHAR));
                    }

                    rank++;
                    if (rank > 5) {
                        break;
                    }
                }
            }
        }

        logger.debug("Converted analysis result to {} Timestream points", points.size());
        return points;
    }

    private static String truncateString(String str, int maxLength) {
        if (str == null) {
            return "";
        }
        if (str.length() <= maxLength) {
            return str;
        }
        return str.substring(0, maxLength - 3) + "...";
    }
}
