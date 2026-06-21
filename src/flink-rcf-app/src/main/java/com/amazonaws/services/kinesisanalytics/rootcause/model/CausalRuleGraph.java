/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

public class CausalRuleGraph {
    private String graphId;
    private String name;
    private String description;
    private Map<String, CausalNode> nodes;
    private Map<String, CausalEdge> edges;
    private Map<String, List<CausalEdge>> outgoingEdges;
    private Map<String, List<CausalEdge>> incomingEdges;
    private Map<String, CausalRule> rules;
    private long version;
    private String lastUpdated;

    public CausalRuleGraph() {
        this.nodes = new HashMap<>();
        this.edges = new HashMap<>();
        this.outgoingEdges = new HashMap<>();
        this.incomingEdges = new HashMap<>();
        this.rules = new HashMap<>();
    }

    public CausalRuleGraph(String graphId, String name) {
        this();
        this.graphId = graphId;
        this.name = name;
    }

    public void addNode(CausalNode node) {
        nodes.put(node.getId(), node);
        outgoingEdges.computeIfAbsent(node.getId(), k -> new ArrayList<>());
        incomingEdges.computeIfAbsent(node.getId(), k -> new ArrayList<>());
    }

    public void addEdge(CausalEdge edge) {
        edges.put(edge.getId(), edge);
        outgoingEdges.computeIfAbsent(edge.getSourceNodeId(), k -> new ArrayList<>()).add(edge);
        incomingEdges.computeIfAbsent(edge.getTargetNodeId(), k -> new ArrayList<>()).add(edge);
    }

    public void addRule(CausalRule rule) {
        rules.put(rule.getRuleId(), rule);
    }

    public CausalNode getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    public CausalEdge getEdge(String edgeId) {
        return edges.get(edgeId);
    }

    public CausalRule getRule(String ruleId) {
        return rules.get(ruleId);
    }

    public List<CausalEdge> getOutgoingEdges(String nodeId) {
        return outgoingEdges.getOrDefault(nodeId, Collections.emptyList());
    }

    public List<CausalEdge> getIncomingEdges(String nodeId) {
        return incomingEdges.getOrDefault(nodeId, Collections.emptyList());
    }

    public List<CausalNode> getSuccessors(String nodeId) {
        List<CausalNode> successors = new ArrayList<>();
        for (CausalEdge edge : getOutgoingEdges(nodeId)) {
            CausalNode target = nodes.get(edge.getTargetNodeId());
            if (target != null) {
                successors.add(target);
            }
        }
        return successors;
    }

    public List<CausalNode> getPredecessors(String nodeId) {
        List<CausalNode> predecessors = new ArrayList<>();
        for (CausalEdge edge : getIncomingEdges(nodeId)) {
            CausalNode source = nodes.get(edge.getSourceNodeId());
            if (source != null) {
                predecessors.add(source);
            }
        }
        return predecessors;
    }

    public List<CausalNode> findRootCauses(String targetNodeId, int maxDepth) {
        List<CausalNode> rootCauses = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        Queue<String> queue = new LinkedList<>();
        Map<String, Integer> depthMap = new HashMap<>();

        queue.offer(targetNodeId);
        depthMap.put(targetNodeId, 0);
        visited.add(targetNodeId);

        while (!queue.isEmpty()) {
            String currentId = queue.poll();
            int currentDepth = depthMap.get(currentId);

            if (currentDepth > maxDepth) {
                continue;
            }

            List<CausalNode> predecessors = getPredecessors(currentId);
            if (predecessors.isEmpty() && currentDepth > 0) {
                CausalNode node = nodes.get(currentId);
                if (node != null) {
                    rootCauses.add(node);
                }
            }

            for (CausalNode pred : predecessors) {
                if (!visited.contains(pred.getId())) {
                    visited.add(pred.getId());
                    queue.offer(pred.getId());
                    depthMap.put(pred.getId(), currentDepth + 1);
                }
            }
        }

        return rootCauses;
    }

    public List<CausalPath> findAllPaths(String sourceNodeId, String targetNodeId, int maxDepth) {
        List<CausalPath> paths = new ArrayList<>();
        List<String> currentPath = new ArrayList<>();
        Set<String> visited = new HashSet<>();
        dfsFindPaths(sourceNodeId, targetNodeId, maxDepth, 0, currentPath, visited, paths);
        return paths;
    }

    private void dfsFindPaths(String currentId, String targetId, int maxDepth, int currentDepth,
                              List<String> currentPath, Set<String> visited, List<CausalPath> paths) {
        if (currentDepth > maxDepth) {
            return;
        }

        currentPath.add(currentId);
        visited.add(currentId);

        if (currentId.equals(targetId)) {
            CausalPath path = new CausalPath();
            for (String nodeId : currentPath) {
                path.addNode(nodes.get(nodeId));
            }
            for (int i = 0; i < currentPath.size() - 1; i++) {
                String fromId = currentPath.get(i);
                String toId = currentPath.get(i + 1);
                for (CausalEdge edge : getOutgoingEdges(fromId)) {
                    if (edge.getTargetNodeId().equals(toId)) {
                        path.addEdge(edge);
                        break;
                    }
                }
            }
            paths.add(path);
        } else {
            for (CausalNode successor : getSuccessors(currentId)) {
                if (!visited.contains(successor.getId())) {
                    dfsFindPaths(successor.getId(), targetId, maxDepth, currentDepth + 1,
                            currentPath, visited, paths);
                }
            }
        }

        currentPath.remove(currentPath.size() - 1);
        visited.remove(currentId);
    }

    public List<CausalRule> getRulesForEdge(String sourceNodeId, String targetNodeId) {
        List<CausalRule> matchingRules = new ArrayList<>();
        for (CausalRule rule : rules.values()) {
            if (rule.isEnabled() &&
                    sourceNodeId.equals(rule.getSourceNodeId()) &&
                    targetNodeId.equals(rule.getTargetNodeId())) {
                matchingRules.add(rule);
            }
        }
        return matchingRules;
    }

    public List<CausalRule> getEnabledRules() {
        List<CausalRule> enabledRules = new ArrayList<>();
        for (CausalRule rule : rules.values()) {
            if (rule.isEnabled()) {
                enabledRules.add(rule);
            }
        }
        return enabledRules;
    }

    public Set<String> getNodeIdsByStream(String streamId) {
        Set<String> nodeIds = new HashSet<>();
        for (CausalNode node : nodes.values()) {
            if (streamId.equals(node.getStreamId())) {
                nodeIds.add(node.getId());
            }
        }
        return nodeIds;
    }

    public String getGraphId() {
        return graphId;
    }

    public void setGraphId(String graphId) {
        this.graphId = graphId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Map<String, CausalNode> getNodes() {
        return nodes;
    }

    public Map<String, CausalEdge> getEdges() {
        return edges;
    }

    public Map<String, CausalRule> getRules() {
        return rules;
    }

    public long getVersion() {
        return version;
    }

    public void setVersion(long version) {
        this.version = version;
    }

    public String getLastUpdated() {
        return lastUpdated;
    }

    public void setLastUpdated(String lastUpdated) {
        this.lastUpdated = lastUpdated;
    }

    public static class CausalPath {
        private List<CausalNode> nodes;
        private List<CausalEdge> edges;
        private double totalWeight;

        public CausalPath() {
            this.nodes = new ArrayList<>();
            this.edges = new ArrayList<>();
            this.totalWeight = 0.0;
        }

        public void addNode(CausalNode node) {
            nodes.add(node);
        }

        public void addEdge(CausalEdge edge) {
            edges.add(edge);
            totalWeight += edge.getWeight();
        }

        public List<CausalNode> getNodes() {
            return nodes;
        }

        public List<CausalEdge> getEdges() {
            return edges;
        }

        public double getTotalWeight() {
            return totalWeight;
        }

        public int getLength() {
            return edges.size();
        }

        public CausalNode getSource() {
            return nodes.isEmpty() ? null : nodes.get(0);
        }

        public CausalNode getTarget() {
            return nodes.isEmpty() ? null : nodes.get(nodes.size() - 1);
        }
    }
}
