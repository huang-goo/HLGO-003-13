/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.rootcause.model;

import java.util.HashMap;
import java.util.Map;

public class CausalNode {
    private String id;
    private String name;
    private String streamId;
    private NodeType type;
    private Map<String, String> attributes;

    public enum NodeType {
        METRIC,
        ANOMALY,
        COMPONENT,
        PROCESS_STAGE
    }

    public CausalNode() {
        this.attributes = new HashMap<>();
    }

    public CausalNode(String id, String name, String streamId, NodeType type) {
        this.id = id;
        this.name = name;
        this.streamId = streamId;
        this.type = type;
        this.attributes = new HashMap<>();
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public NodeType getType() {
        return type;
    }

    public void setType(NodeType type) {
        this.type = type;
    }

    public Map<String, String> getAttributes() {
        return attributes;
    }

    public void setAttributes(Map<String, String> attributes) {
        this.attributes = attributes;
    }

    public void addAttribute(String key, String value) {
        this.attributes.put(key, value);
    }

    public String getAttribute(String key) {
        return this.attributes.get(key);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CausalNode that = (CausalNode) o;
        return id != null ? id.equals(that.id) : that.id == null;
    }

    @Override
    public int hashCode() {
        return id != null ? id.hashCode() : 0;
    }

    @Override
    public String toString() {
        return "CausalNode{" +
                "id='" + id + '\'' +
                ", name='" + name + '\'' +
                ", streamId='" + streamId + '\'' +
                ", type=" + type +
                '}';
    }
}
