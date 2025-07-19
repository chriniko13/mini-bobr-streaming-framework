package com.second.mini.bobr.streaming.framework.core.sink;

import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;

@Slf4j
public class DAGStreamSinkNetwork<T> extends DAGNodeNetwork<T> {

    private final ConcurrentLinkedQueue<T> elementsToProcess;
    private final BiConsumer<Logger, T> consumerLogic;
    private final Class<T> inputClassType;

    public DAGStreamSinkNetwork(String nodeName, String hostname, int port,
                                BiConsumer<Logger, T> consumerLogic, Class<T> inputClassType) {
        super(nodeName, hostname, port);
        this.inputClassType = inputClassType;
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
        this.consumerLogic = consumerLogic;
    }

    @Override
    protected void handleConnection(Socket socket) {
        try {
            T inputData = receiveData(socket, inputClassType);
            process(inputData);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void execute() {
        while (!Thread.currentThread().isInterrupted()) {
            T t = elementsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            consumerLogic.accept(log, t);
            elementsToProcess.poll();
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
        elementsToProcess.add(elem);
    }
}
