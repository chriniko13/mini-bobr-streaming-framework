package com.second.mini.bobr.streaming.framework.core.sink;

import com.second.mini.bobr.streaming.framework.core.topology.DAGNode;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;

@Slf4j
public class DAGStreamSink<T> extends DAGNode<T> {

    private final ConcurrentLinkedDeque<T> elemsToProcess;
    private final BiConsumer<Logger, T> sinkLogic;

    private final String nodeName;

    public DAGStreamSink(BiConsumer<Logger, T> sinkLogic, String nodeName) {
        this.sinkLogic = sinkLogic;
        this.nodeName = nodeName;
        this.elemsToProcess = new ConcurrentLinkedDeque<>();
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

            sinkLogic.accept(log, t);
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
