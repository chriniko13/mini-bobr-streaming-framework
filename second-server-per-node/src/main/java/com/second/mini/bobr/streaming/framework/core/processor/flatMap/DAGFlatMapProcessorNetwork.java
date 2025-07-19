package com.second.mini.bobr.streaming.framework.core.processor.flatMap;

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


// TODO  Explore combining FlatMap with other operators
// TODO  (like Connect or Window) for more complex data transformation pipelines.
public class DAGFlatMapProcessorNetwork<T, R> extends DAGNodeNetwork<T> {

    private final Function<T, Iterable<R>> flatMapFunction;
    private final String nextNodeName;

    private final ConcurrentLinkedQueue<T> elementsToProcess;
    private final Class<T> inputClassType;

    public DAGFlatMapProcessorNetwork(String nodeName,
                                      String hostname, int port,
                                      Function<T, Iterable<R>> flatMapFunction, String nextNodeName, Class<T> inputClassType) {
        super(nodeName, hostname, port);
        this.flatMapFunction = flatMapFunction;
        this.nextNodeName = nextNodeName;
        this.inputClassType = inputClassType;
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

            Iterable<R> result = flatMapFunction.apply(t);

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

            for (R r : result) {
                // Send processed result to the next node
                try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                    sendData(nextSocket, r);
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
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
