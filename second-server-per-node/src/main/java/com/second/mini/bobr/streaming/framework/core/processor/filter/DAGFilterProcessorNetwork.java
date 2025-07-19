package com.second.mini.bobr.streaming.framework.core.processor.filter;

import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;

@Slf4j
public class DAGFilterProcessorNetwork<T> extends DAGNodeNetwork<T> {

    private final Predicate<T> filter;
    private final Class<T> inputClassType;

    private final String nextNodeName;

    private final ConcurrentLinkedQueue<T> elementsToProcess;

    public DAGFilterProcessorNetwork(String nodeName, String hostname, int port,
                                     Predicate<T> filter, Class<T> inputClassType,
                                     String nextNodeName) {
        super(nodeName, hostname, port);
        this.filter = filter;
        this.inputClassType = inputClassType;
        this.nextNodeName = nextNodeName;
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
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
    protected void execute() {
        while (!Thread.currentThread().isInterrupted()) {
            T t = elementsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

            boolean passed = filter.test(t);
            if (passed) {
                // Send processed result to the next node
                try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                    sendData(nextSocket, t);
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
            } else {
                log.info("elem '{}' did not satisfied the predicate!", t);
            }

            elementsToProcess.poll();

        }
    }

    @Override
    public void process(T elem) {
        elementsToProcess.add(elem);
    }

    @Override
    public void snapshotState() {
    }

    @Override
    protected void loadState(Map<String, Object> stateByLabels) {
    }

}
