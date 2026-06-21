/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.loader;

import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalEdge;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalNode;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRule;
import com.amazonaws.services.kinesisanalytics.rootcause.model.CausalRuleGraph;
import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

public class RuleHotLoader {
    private static final Logger logger = LoggerFactory.getLogger(RuleHotLoader.class);

    private final String configPath;
    private final boolean isResource;
    private final AtomicReference<CausalRuleGraph> currentGraph;
    private WatchService watchService;
    private Thread watchThread;
    private volatile boolean running = false;
    private final List<RuleGraphChangeListener> listeners;

    public interface RuleGraphChangeListener {
        void onGraphChanged(CausalRuleGraph oldGraph, CausalRuleGraph newGraph);
    }

    public RuleHotLoader(String configPath) {
        this(configPath, false);
    }

    public RuleHotLoader(String configPath, boolean isResource) {
        this.configPath = configPath;
        this.isResource = isResource;
        this.currentGraph = new AtomicReference<>();
        this.listeners = new ArrayList<>();
    }

    public void addChangeListener(RuleGraphChangeListener listener) {
        listeners.add(listener);
    }

    public void removeChangeListener(RuleGraphChangeListener listener) {
        listeners.remove(listener);
    }

    public CausalRuleGraph load() throws IOException {
        CausalRuleGraph graph = loadFromConfig();
        currentGraph.set(graph);
        logger.info("Loaded causal rule graph: {} nodes, {} edges, {} rules",
                graph.getNodes().size(), graph.getEdges().size(), graph.getRules().size());
        return graph;
    }

    public CausalRuleGraph getCurrentGraph() {
        return currentGraph.get();
    }

    public void startHotReload() throws IOException {
        if (isResource) {
            logger.warn("Hot reload is not supported for resource files");
            return;
        }

        File configFile = new File(configPath);
        if (!configFile.exists()) {
            throw new IOException("Config file not found: " + configPath);
        }

        watchService = FileSystems.getDefault().newWatchService();
        Path dirPath = configFile.getParentFile().toPath();
        dirPath.register(watchService, StandardWatchEventKinds.ENTRY_MODIFY);

        running = true;
        watchThread = new Thread(this::watchLoop, "rule-graph-watcher");
        watchThread.setDaemon(true);
        watchThread.start();

        logger.info("Started hot reload watcher for: {}", configPath);
    }

    public void stopHotReload() {
        running = false;
        if (watchThread != null) {
            watchThread.interrupt();
        }
        if (watchService != null) {
            try {
                watchService.close();
            } catch (IOException e) {
                logger.error("Error closing watch service", e);
            }
        }
        logger.info("Stopped hot reload watcher");
    }

    private void watchLoop() {
        while (running) {
            try {
                WatchKey key = watchService.take();
                for (WatchEvent<?> event : key.pollEvents()) {
                    if (event.kind() == StandardWatchEventKinds.ENTRY_MODIFY) {
                        Path changed = (Path) event.context();
                        File configFile = new File(configPath);
                        if (changed.getFileName().toString().equals(configFile.getName())) {
                            handleConfigChange();
                        }
                    }
                }
                key.reset();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                logger.error("Error in watch loop", e);
            }
        }
    }

    private void handleConfigChange() {
        try {
            Thread.sleep(500);

            CausalRuleGraph oldGraph = currentGraph.get();
            CausalRuleGraph newGraph = loadFromConfig();

            if (validateGraph(newGraph)) {
                currentGraph.set(newGraph);
                logger.info("Rule graph reloaded: version {}", newGraph.getVersion());

                for (RuleGraphChangeListener listener : listeners) {
                    try {
                        listener.onGraphChanged(oldGraph, newGraph);
                    } catch (Exception e) {
                        logger.error("Error in change listener", e);
                    }
                }
            } else {
                logger.warn("New rule graph validation failed, keeping current version");
            }
        } catch (Exception e) {
            logger.error("Error reloading config", e);
        }
    }

    private CausalRuleGraph loadFromConfig() throws IOException {
        Reader reader = null;
        try {
            if (isResource) {
                InputStream is = getClass().getClassLoader().getResourceAsStream(configPath);
                if (is == null) {
                    throw new IOException("Resource not found: " + configPath);
                }
                reader = new InputStreamReader(is);
            } else {
                reader = new FileReader(configPath);
            }

            JsonObject jsonObject = JsonParser.parseReader(reader).getAsJsonObject();
            return parseGraph(jsonObject);
        } finally {
            if (reader != null) {
                try {
                    reader.close();
                } catch (IOException e) {
                    logger.warn("Error closing reader", e);
                }
            }
        }
    }

    private CausalRuleGraph parseGraph(JsonObject jsonObject) {
        CausalRuleGraph graph = new CausalRuleGraph();

        if (jsonObject.has("graphId")) {
            graph.setGraphId(jsonObject.get("graphId").getAsString());
        }
        if (jsonObject.has("name")) {
            graph.setName(jsonObject.get("name").getAsString());
        }
        if (jsonObject.has("description")) {
            graph.setDescription(jsonObject.get("description").getAsString());
        }
        if (jsonObject.has("version")) {
            graph.setVersion(jsonObject.get("version").getAsLong());
        }
        if (jsonObject.has("lastUpdated")) {
            graph.setLastUpdated(jsonObject.get("lastUpdated").getAsString());
        }

        if (jsonObject.has("nodes")) {
            JsonArray nodesArray = jsonObject.getAsJsonArray("nodes");
            for (JsonElement nodeElem : nodesArray) {
                CausalNode node = parseNode(nodeElem.getAsJsonObject());
                graph.addNode(node);
            }
        }

        if (jsonObject.has("edges")) {
            JsonArray edgesArray = jsonObject.getAsJsonArray("edges");
            for (JsonElement edgeElem : edgesArray) {
                CausalEdge edge = parseEdge(edgeElem.getAsJsonObject());
                graph.addEdge(edge);
            }
        }

        if (jsonObject.has("rules")) {
            JsonArray rulesArray = jsonObject.getAsJsonArray("rules");
            for (JsonElement ruleElem : rulesArray) {
                CausalRule rule = parseRule(ruleElem.getAsJsonObject());
                graph.addRule(rule);
            }
        }

        return graph;
    }

    private CausalNode parseNode(JsonObject nodeObj) {
        CausalNode node = new CausalNode();
        node.setId(nodeObj.get("id").getAsString());
        node.setName(nodeObj.has("name") ? nodeObj.get("name").getAsString() : node.getId());
        node.setStreamId(nodeObj.has("streamId") ? nodeObj.get("streamId").getAsString() : null);

        if (nodeObj.has("type")) {
            node.setType(CausalNode.NodeType.valueOf(nodeObj.get("type").getAsString().toUpperCase()));
        }

        if (nodeObj.has("attributes")) {
            JsonObject attrsObj = nodeObj.getAsJsonObject("attributes");
            for (String key : attrsObj.keySet()) {
                node.addAttribute(key, attrsObj.get(key).getAsString());
            }
        }

        return node;
    }

    private CausalEdge parseEdge(JsonObject edgeObj) {
        CausalEdge edge = new CausalEdge();
        edge.setId(edgeObj.get("id").getAsString());
        edge.setSourceNodeId(edgeObj.get("sourceNodeId").getAsString());
        edge.setTargetNodeId(edgeObj.get("targetNodeId").getAsString());

        if (edgeObj.has("weight")) {
            edge.setWeight(edgeObj.get("weight").getAsDouble());
        }
        if (edgeObj.has("expectedDelayMs")) {
            edge.setExpectedDelayMs(edgeObj.get("expectedDelayMs").getAsLong());
        }
        if (edgeObj.has("maxDelayMs")) {
            edge.setMaxDelayMs(edgeObj.get("maxDelayMs").getAsLong());
        }
        if (edgeObj.has("type")) {
            edge.setType(CausalEdge.EdgeType.valueOf(edgeObj.get("type").getAsString().toUpperCase()));
        }

        if (edgeObj.has("attributes")) {
            JsonObject attrsObj = edgeObj.getAsJsonObject("attributes");
            for (String key : attrsObj.keySet()) {
                edge.addAttribute(key, attrsObj.get(key).getAsString());
            }
        }

        return edge;
    }

    private CausalRule parseRule(JsonObject ruleObj) {
        CausalRule rule = new CausalRule();
        rule.setRuleId(ruleObj.get("ruleId").getAsString());
        rule.setRuleName(ruleObj.has("ruleName") ? ruleObj.get("ruleName").getAsString() : rule.getRuleId());
        rule.setDescription(ruleObj.has("description") ? ruleObj.get("description").getAsString() : null);

        if (ruleObj.has("priority")) {
            rule.setPriority(ruleObj.get("priority").getAsInt());
        }
        if (ruleObj.has("weight")) {
            rule.setWeight(ruleObj.get("weight").getAsDouble());
        }
        if (ruleObj.has("ruleType")) {
            rule.setRuleType(CausalRule.RuleType.valueOf(ruleObj.get("ruleType").getAsString().toUpperCase()));
        }
        if (ruleObj.has("sourceNodeId")) {
            rule.setSourceNodeId(ruleObj.get("sourceNodeId").getAsString());
        }
        if (ruleObj.has("targetNodeId")) {
            rule.setTargetNodeId(ruleObj.get("targetNodeId").getAsString());
        }
        if (ruleObj.has("expectedLatencyMs")) {
            rule.setExpectedLatencyMs(ruleObj.get("expectedLatencyMs").getAsLong());
        }
        if (ruleObj.has("explanationTemplate")) {
            rule.setExplanationTemplate(ruleObj.get("explanationTemplate").getAsString());
        }
        if (ruleObj.has("enabled")) {
            rule.setEnabled(ruleObj.get("enabled").getAsBoolean());
        }
        if (ruleObj.has("version")) {
            rule.setVersion(ruleObj.get("version").getAsLong());
        }
        if (ruleObj.has("createdAt")) {
            rule.setCreatedAt(ruleObj.get("createdAt").getAsString());
        }
        if (ruleObj.has("updatedAt")) {
            rule.setUpdatedAt(ruleObj.get("updatedAt").getAsString());
        }

        if (ruleObj.has("conditionExpressions")) {
            JsonArray condArray = ruleObj.getAsJsonArray("conditionExpressions");
            List<String> conditions = new ArrayList<>();
            for (JsonElement condElem : condArray) {
                conditions.add(condElem.getAsString());
            }
            rule.setConditionExpressions(conditions);
        }

        if (ruleObj.has("parameters")) {
            JsonObject paramsObj = ruleObj.getAsJsonObject("parameters");
            for (String key : paramsObj.keySet()) {
                rule.getParameters().put(key, paramsObj.get(key).getAsString());
            }
        }

        return rule;
    }

    private boolean validateGraph(CausalRuleGraph graph) {
        if (graph.getNodes().isEmpty()) {
            logger.error("Validation failed: graph has no nodes");
            return false;
        }

        for (CausalEdge edge : graph.getEdges().values()) {
            if (!graph.getNodes().containsKey(edge.getSourceNodeId())) {
                logger.error("Validation failed: edge {} references unknown source node {}",
                        edge.getId(), edge.getSourceNodeId());
                return false;
            }
            if (!graph.getNodes().containsKey(edge.getTargetNodeId())) {
                logger.error("Validation failed: edge {} references unknown target node {}",
                        edge.getId(), edge.getTargetNodeId());
                return false;
            }
        }

        for (CausalRule rule : graph.getRules().values()) {
            if (rule.getSourceNodeId() != null && !graph.getNodes().containsKey(rule.getSourceNodeId())) {
                logger.warn("Rule {} references unknown source node {}", rule.getRuleId(), rule.getSourceNodeId());
            }
            if (rule.getTargetNodeId() != null && !graph.getNodes().containsKey(rule.getTargetNodeId())) {
                logger.warn("Rule {} references unknown target node {}", rule.getRuleId(), rule.getTargetNodeId());
            }
        }

        return true;
    }
}
