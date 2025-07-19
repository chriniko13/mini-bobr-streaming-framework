package com.second.mini.bobr.streaming.framework.core.processor.map;

import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import com.second.mini.bobr.streaming.framework.core.topology.DAGNode;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

public class DAGMapProcessor<T, R> extends DAGNode<T> {

    private final ConcurrentLinkedQueue<T> elemsToProcess;

    private final Function<T, R> function;
    private final String nextNodeName;

    private final String nodeName;

    public DAGMapProcessor(Function<T, R> function, String nextNodeName, String nodeName) {
        this.nodeName = nodeName;
        this.elemsToProcess = new ConcurrentLinkedQueue<>();

        this.function = function;
        this.nextNodeName = nextNodeName;
    }


    @Override
    public String nodeName() {
        return nodeName;
    }

    @Override
    public void execute() {
        while (!Thread.currentThread().isInterrupted()) {
            T t = elemsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            R r = function.apply(t);
            // Pass the result to the next node
            @SuppressWarnings("unchecked")
            DAGNode<R> nextNode = (DAGNode<R>) DAGManager.getInstance().getNode(nextNodeName);
            nextNode.process(r);
            elemsToProcess.poll();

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
        // add to queue so to get grabbed from execute
        elemsToProcess.add(elem);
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
