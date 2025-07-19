package com.second.mini.bobr.streaming.framework.core.processor.map;

import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

public class DAGMapProcessorNetwork<T, R> extends DAGNodeNetwork<T> {

    private final Function<T, R> function;
    private final Class<T> inputClassType;
    private final String nextNodeName;

    private final ConcurrentLinkedQueue<T> elementsToProcess;

    public DAGMapProcessorNetwork(String nodeName, String hostname, int port,
                                  Function<T, R> function,
                                  Class<T> inputClassType,
                                  String nextNodeName) {
        super(nodeName, hostname, port);
        this.function = function;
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
    public void execute() {
        while (!Thread.currentThread().isInterrupted()) {

            T t = elementsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            R result = function.apply(t);

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();


            // Send processed result to the next node
            try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                sendData(nextSocket, result);
            } catch (IOException ex) {
                throw new UncheckedIOException(ex);
            }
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
