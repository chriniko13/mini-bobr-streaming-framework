package com.second.mini.bobr.streaming.framework.core.processor.map;

import com.fasterxml.jackson.core.type.TypeReference;
import com.second.mini.bobr.streaming.framework.core.message.StreamData;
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

public class DAGMapProcessor2Network<K, T, R> extends DAGNodeNetwork<StreamData<K, T>> {

    private final Function<T, R> function;

    private final Class<K> keyClass;
    private final Class<T> inputClassType;

    private final String nextNodeName;

    private final ConcurrentLinkedQueue<StreamData<K, T>> elementsToProcess;

    public DAGMapProcessor2Network(String nodeName, String hostname, int port,
                                   Function<T, R> function,
                                   Class<K> keyClass,
                                   Class<T> inputClassType,
                                   String nextNodeName) {
        super(nodeName, hostname, port);
        this.function = function;
        this.keyClass = keyClass;
        this.inputClassType = inputClassType;
        this.nextNodeName = nextNodeName;
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
    }

    @Override
    protected void handleConnection(Socket socket) {
        try {
            StreamData<K, T> input = receiveDataStreamData(socket, new TypeReference<StreamData<K, T>>() {
            });
            process(input);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void execute() {
        while (!Thread.currentThread().isInterrupted()) {

            StreamData<K, T> t = elementsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            R r = function.apply(t.getValue());
            StreamData<K, R> resultStreamData = new StreamData<>(t.getKey(), r);

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();


            // Send processed result to the next node
            try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                sendData(nextSocket, resultStreamData);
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
    public void process(StreamData<K, T> elem) {
        elementsToProcess.add(elem);
    }

}
