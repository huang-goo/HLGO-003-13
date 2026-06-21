/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.temporal;

import com.amazonaws.services.kinesisanalytics.rootcause.model.AnomalyEvent;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

public class TemporalCorrelator {
    private static final Logger logger = LoggerFactory.getLogger(TemporalCorrelator.class);

    private static final String STREAM_6 = "stream6";
    private static final String STREAM_9 = "stream9";
    private static final String STREAM_11 = "stream11";

    private static final long DEFAULT_STREAM6_TO_9_DELAY_MS = 360000L;
    private static final long DEFAULT_STREAM9_TO_11_DELAY_MS = 900000L;
    private static final long DEFAULT_STREAM6_TO_11_DELAY_MS = 1260000L;

    private static final long DEFAULT_TOLERANCE_MS = 300000L;

    private Map<String, Long> expectedDelaysMs;
    private Map<String, Long> toleranceDelaysMs;
    private Map<String, LinkedList<AnomalyEvent>> streamAnomalyBuffer;
    private int maxBufferSize;
    private long maxAnomalyAgeMs;

    public TemporalCorrelator() {
        this.expectedDelaysMs = new HashMap<>();
        this.toleranceDelaysMs = new HashMap<>();
        this.streamAnomalyBuffer = new HashMap<>();
        this.maxBufferSize = 100;
        this.maxAnomalyAgeMs = 3600000L;

        expectedDelaysMs.put("stream6->stream9", DEFAULT_STREAM6_TO_9_DELAY_MS);
        expectedDelaysMs.put("stream9->stream11", DEFAULT_STREAM9_TO_11_DELAY_MS);
        expectedDelaysMs.put("stream6->stream11", DEFAULT_STREAM6_TO_11_DELAY_MS);

        toleranceDelaysMs.put("stream6->stream9", DEFAULT_TOLERANCE_MS);
        toleranceDelaysMs.put("stream9->stream11", DEFAULT_TOLERANCE_MS);
        toleranceDelaysMs.put("stream6->stream11", DEFAULT_TOLERANCE_MS * 2);

        streamAnomalyBuffer.put(STREAM_6, new LinkedList<>());
        streamAnomalyBuffer.put(STREAM_9, new LinkedList<>());
        streamAnomalyBuffer.put(STREAM_11, new LinkedList<>());
    }

    public void addAnomalyEvent(AnomalyEvent event) {
        if (event == null || event.getStreamId() == null) {
            return;
        }

        LinkedList<AnomalyEvent> buffer = streamAnomalyBuffer.get(event.getStreamId());
        if (buffer == null) {
            buffer = new LinkedList<>();
            streamAnomalyBuffer.put(event.getStreamId(), buffer);
        }

        synchronized (buffer) {
            buffer.add(event);
            if (buffer.size() > maxBufferSize) {
                buffer.removeFirst();
            }
        }

        cleanupOldEvents(event.getStreamId(), event.getTimestamp());
        logger.debug("Added anomaly event to stream {}: {}", event.getStreamId(), event.getEventId());
    }

    public List<TemporalCorrelationResult> findCorrelatedAnomalies(AnomalyEvent targetEvent) {
        List<TemporalCorrelationResult> results = new ArrayList<>();
        String targetStream = targetEvent.getStreamId();
        long targetTime = targetEvent.getTimestamp();

        for (String sourceStream : streamAnomalyBuffer.keySet()) {
            if (sourceStream.equals(targetStream)) {
                continue;
            }

            String flowKey = sourceStream + "->" + targetStream;
            if (!isValidFlowDirection(sourceStream, targetStream)) {
                continue;
            }

            long expectedDelay = expectedDelaysMs.getOrDefault(flowKey, 0L);
            long tolerance = toleranceDelaysMs.getOrDefault(flowKey, DEFAULT_TOLERANCE_MS);

            LinkedList<AnomalyEvent> sourceBuffer = streamAnomalyBuffer.get(sourceStream);
            if (sourceBuffer == null) {
                continue;
            }

            synchronized (sourceBuffer) {
                for (AnomalyEvent sourceEvent : sourceBuffer) {
                    long actualDelay = targetTime - sourceEvent.getTimestamp();

                    if (actualDelay < 0) {
                        continue;
                    }

                    double temporalScore = calculateTemporalScore(
                            actualDelay, expectedDelay, tolerance);

                    if (temporalScore > 0.0) {
                        TemporalCorrelationResult result = new TemporalCorrelationResult();
                        result.setSourceEvent(sourceEvent);
                        result.setTargetEvent(targetEvent);
                        result.setActualDelayMs(actualDelay);
                        result.setExpectedDelayMs(expectedDelay);
                        result.setToleranceMs(tolerance);
                        result.setTemporalScore(temporalScore);
                        result.setFlowDirection(flowKey);
                        results.add(result);
                    }
                }
            }
        }

        Collections.sort(results, Comparator.comparingDouble(
                TemporalCorrelationResult::getTemporalScore).reversed());

        logger.debug("Found {} temporal correlations for target {}", results.size(), targetEvent.getEventId());
        return results;
    }

    public boolean isValidFlowDirection(String sourceStream, String targetStream) {
        if (STREAM_6.equals(sourceStream)) {
            return STREAM_9.equals(targetStream) || STREAM_11.equals(targetStream);
        } else if (STREAM_9.equals(sourceStream)) {
            return STREAM_11.equals(targetStream);
        }
        return false;
    }

    private double calculateTemporalScore(long actualDelay, long expectedDelay, long tolerance) {
        if (expectedDelay <= 0) {
            return actualDelay >= 0 ? 0.5 : 0.0;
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

    public List<TemporalChainResult> findTemporalChains(AnomalyEvent targetEvent, int maxDepth) {
        List<TemporalChainResult> chains = new ArrayList<>();
        List<AnomalyEvent> currentChain = new ArrayList<>();
        SetBacktraceWrapper visited = new SetBacktraceWrapper();

        findChainsDfs(targetEvent, maxDepth, 0, currentChain, visited, chains);

        chains.sort(Comparator.comparingDouble(TemporalChainResult::getChainScore).reversed());
        return chains;
    }

    private void findChainsDfs(AnomalyEvent currentEvent, int maxDepth, int currentDepth,
                               List<AnomalyEvent> currentChain, SetBacktraceWrapper visited,
                               List<TemporalChainResult> chains) {
        if (currentDepth > maxDepth) {
            return;
        }

        currentChain.add(0, currentEvent);
        visited.add(currentEvent.getEventId());

        if (currentDepth > 0) {
            TemporalChainResult chainResult = buildChainResult(currentChain);
            if (chainResult.getChainScore() > 0.0) {
                chains.add(chainResult);
            }
        }

        List<TemporalCorrelationResult> correlations = findCorrelatedAnomalies(currentEvent);
        for (TemporalCorrelationResult corr : correlations) {
            AnomalyEvent sourceEvent = corr.getSourceEvent();
            if (!visited.contains(sourceEvent.getEventId())) {
                findChainsDfs(sourceEvent, maxDepth, currentDepth + 1,
                        currentChain, visited, chains);
            }
        }

        currentChain.remove(0);
        visited.remove(currentEvent.getEventId());
    }

    private TemporalChainResult buildChainResult(List<AnomalyEvent> chain) {
        TemporalChainResult result = new TemporalChainResult();
        result.setEvents(new ArrayList<>(chain));

        double totalScore = 0.0;
        long totalDelay = 0;
        int validPairs = 0;

        for (int i = 0; i < chain.size() - 1; i++) {
            AnomalyEvent source = chain.get(i);
            AnomalyEvent target = chain.get(i + 1);

            String flowKey = source.getStreamId() + "->" + target.getStreamId();
            long expectedDelay = expectedDelaysMs.getOrDefault(flowKey, 0L);
            long tolerance = toleranceDelaysMs.getOrDefault(flowKey, DEFAULT_TOLERANCE_MS);
            long actualDelay = target.getTimestamp() - source.getTimestamp();

            if (actualDelay > 0) {
                totalDelay += actualDelay;
                totalScore += calculateTemporalScore(actualDelay, expectedDelay, tolerance);
                validPairs++;
            }
        }

        result.setTotalDelayMs(totalDelay);
        result.setChainScore(validPairs > 0 ? totalScore / validPairs : 0.0);
        result.setLength(chain.size());

        return result;
    }

    public double calculatePathTemporalConsistency(CausalRuleGraph.CausalPath path,
                                                    Map<String, AnomalyEvent> eventMap) {
        if (path == null || path.getNodes().size() < 2) {
            return 1.0;
        }

        double totalScore = 0.0;
        int validPairs = 0;

        for (int i = 0; i < path.getNodes().size() - 1; i++) {
            String sourceNodeId = path.getNodes().get(i).getId();
            String targetNodeId = path.getNodes().get(i + 1).getId();

            AnomalyEvent sourceEvent = eventMap.get(sourceNodeId);
            AnomalyEvent targetEvent = eventMap.get(targetNodeId);

            if (sourceEvent != null && targetEvent != null) {
                long actualDelay = targetEvent.getTimestamp() - sourceEvent.getTimestamp();
                CausalEdgeWrapper edgeWrapper = new CausalEdgeWrapper(path.getEdges().get(i));
                long expectedDelay = edgeWrapper.getExpectedDelayMs();
                long tolerance = edgeWrapper.getMaxDelayMs() > 0
                        ? edgeWrapper.getMaxDelayMs() - expectedDelay
                        : DEFAULT_TOLERANCE_MS;

                if (actualDelay >= 0) {
                    totalScore += calculateTemporalScore(actualDelay, expectedDelay, tolerance);
                    validPairs++;
                }
            }
        }

        return validPairs > 0 ? totalScore / validPairs : 0.5;
    }

    private void cleanupOldEvents(String streamId, long currentTime) {
        LinkedList<AnomalyEvent> buffer = streamAnomalyBuffer.get(streamId);
        if (buffer == null) {
            return;
        }

        synchronized (buffer) {
            while (!buffer.isEmpty() &&
                    (currentTime - buffer.getFirst().getTimestamp()) > maxAnomalyAgeMs) {
                buffer.removeFirst();
            }
        }
    }

    public void setExpectedDelay(String flowKey, long delayMs) {
        expectedDelaysMs.put(flowKey, delayMs);
    }

    public void setTolerance(String flowKey, long toleranceMs) {
        toleranceDelaysMs.put(flowKey, toleranceMs);
    }

    public long getExpectedDelayMs(String flowKey) {
        return expectedDelaysMs.getOrDefault(flowKey, 0L);
    }

    public int getMaxBufferSize() {
        return maxBufferSize;
    }

    public void setMaxBufferSize(int maxBufferSize) {
        this.maxBufferSize = maxBufferSize;
    }

    public long getMaxAnomalyAgeMs() {
        return maxAnomalyAgeMs;
    }

    public void setMaxAnomalyAgeMs(long maxAnomalyAgeMs) {
        this.maxAnomalyAgeMs = maxAnomalyAgeMs;
    }

    public static class TemporalCorrelationResult {
        private AnomalyEvent sourceEvent;
        private AnomalyEvent targetEvent;
        private long actualDelayMs;
        private long expectedDelayMs;
        private long toleranceMs;
        private double temporalScore;
        private String flowDirection;

        public AnomalyEvent getSourceEvent() {
            return sourceEvent;
        }

        public void setSourceEvent(AnomalyEvent sourceEvent) {
            this.sourceEvent = sourceEvent;
        }

        public AnomalyEvent getTargetEvent() {
            return targetEvent;
        }

        public void setTargetEvent(AnomalyEvent targetEvent) {
            this.targetEvent = targetEvent;
        }

        public long getActualDelayMs() {
            return actualDelayMs;
        }

        public void setActualDelayMs(long actualDelayMs) {
            this.actualDelayMs = actualDelayMs;
        }

        public long getExpectedDelayMs() {
            return expectedDelayMs;
        }

        public void setExpectedDelayMs(long expectedDelayMs) {
            this.expectedDelayMs = expectedDelayMs;
        }

        public long getToleranceMs() {
            return toleranceMs;
        }

        public void setToleranceMs(long toleranceMs) {
            this.toleranceMs = toleranceMs;
        }

        public double getTemporalScore() {
            return temporalScore;
        }

        public void setTemporalScore(double temporalScore) {
            this.temporalScore = temporalScore;
        }

        public String getFlowDirection() {
            return flowDirection;
        }

        public void setFlowDirection(String flowDirection) {
            this.flowDirection = flowDirection;
        }
    }

    public static class TemporalChainResult {
        private List<AnomalyEvent> events;
        private double chainScore;
        private long totalDelayMs;
        private int length;

        public TemporalChainResult() {
            this.events = new ArrayList<>();
        }

        public List<AnomalyEvent> getEvents() {
            return events;
        }

        public void setEvents(List<AnomalyEvent> events) {
            this.events = events;
        }

        public double getChainScore() {
            return chainScore;
        }

        public void setChainScore(double chainScore) {
            this.chainScore = chainScore;
        }

        public long getTotalDelayMs() {
            return totalDelayMs;
        }

        public void setTotalDelayMs(long totalDelayMs) {
            this.totalDelayMs = totalDelayMs;
        }

        public int getLength() {
            return length;
        }

        public void setLength(int length) {
            this.length = length;
        }

        public AnomalyEvent getRootEvent() {
            return events.isEmpty() ? null : events.get(0);
        }
    }

    private static class SetBacktraceWrapper {
        private final java.util.Set<String> set = new java.util.HashSet<>();

        public void add(String value) {
            set.add(value);
        }

        public boolean contains(String value) {
            return set.contains(value);
        }

        public void remove(String value) {
            set.remove(value);
        }
    }

    private static class CausalEdgeWrapper {
        private final Object edge;

        public CausalEdgeWrapper(Object edge) {
            this.edge = edge;
        }

        public long getExpectedDelayMs() {
            if (edge instanceof com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge) {
                return ((com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge) edge).getExpectedDelayMs();
            }
            return 0L;
        }

        public long getMaxDelayMs() {
            if (edge instanceof com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge) {
                return ((com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge) edge).getMaxDelayMs();
            }
            return 0L;
        }
    }
}
