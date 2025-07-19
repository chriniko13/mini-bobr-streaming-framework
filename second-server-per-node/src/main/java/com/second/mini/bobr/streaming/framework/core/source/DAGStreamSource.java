package com.second.mini.bobr.streaming.framework.core.source;

import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import com.second.mini.bobr.streaming.framework.core.topology.DAGNode;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class DAGStreamSource <T> extends DAGNode<T> {

    private List<T> data;
    private Iterator<T> iterator;
    private String nextNodeName;

    private final String nodeName;

    public DAGStreamSource(List<T> data, String nextNodeName, String nodeName) {
        this.data = data;
        this.iterator = data.iterator();
        this.nextNodeName = nextNodeName;
        this.nodeName = nodeName;
    }

    @Override
    public String nodeName() {
        return nodeName;
    }

    @Override
    public void execute() {
        while(iterator.hasNext()) {
            T next = iterator.next();
            // Pass the data to the next node
            @SuppressWarnings("unchecked")
            DAGNode<T> dagNode = (DAGNode<T>) DAGManager.getInstance().getNode(nextNodeName);
            dagNode.process(next);
        }
    }

    @Override
    public void snapshotState() {
    }

    @Override
    protected void loadState(Map<String, Object> stateByLabels) {
    }

    @Override
    public void process(T elem) {
        // no-op as it is a source.
    }

    @Override
    public String getAddress() {
        throw new UnsupportedOperationException();
    }

    @Override
    public int getPort() {
        throw new UnsupportedOperationException();
    }

}
