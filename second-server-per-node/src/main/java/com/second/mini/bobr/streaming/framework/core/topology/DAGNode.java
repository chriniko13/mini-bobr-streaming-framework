package com.second.mini.bobr.streaming.framework.core.topology;

import java.io.Serializable;
import java.util.Map;

public abstract class DAGNode<T> implements Serializable {

    protected abstract String nodeName();


    // --- start: lifecycle callbacks ---
    protected void open() {
    }

    /**
     * The logic which each DAGNode will execute through thread work dispatching.
     */
    protected abstract void execute();

    protected void close() {
    }
    // --- end: lifecycle callbacks ---


    // --- start: checkpoint API ---
    public abstract void snapshotState();

    protected abstract void loadState(Map<String, Object> stateByLabels);
    // --- end: checkpoint API ---


    // --- start: internal APIs ---

    /**
     * Process acts as async-handover of elems between DAGNodes.
     *
     * @param elem the elem
     */
    @InternalApi
    public abstract void process(T elem);

    @InternalApi
    public abstract String getAddress();

    @InternalApi
    public abstract int getPort();
    // --- end: internal APIs ---

}