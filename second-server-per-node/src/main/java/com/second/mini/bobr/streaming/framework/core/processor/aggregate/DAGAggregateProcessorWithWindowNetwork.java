package com.second.mini.bobr.streaming.framework.core.processor.aggregate;

import com.second.mini.bobr.streaming.framework.core.checkpoint.CheckpointManager;
import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import com.second.mini.bobr.streaming.framework.core.window.Window;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiFunction;
import java.util.function.Supplier;

@Slf4j
public class DAGAggregateProcessorWithWindowNetwork<T, R> extends DAGNodeNetwork<T> {

    private R accumulatedResult;
    private final Supplier<R> accumulatedResultDefaultValue;

    private final BiFunction<R, T, R> aggregatorFunction;
    private final String nextNodeName;

    private final Class<R> accumulatedResultClassType;
    private final Class<T> inputClassType;

    private final ConcurrentLinkedQueue<T> elementsToProcess;

    private final Window<T> window;


    public DAGAggregateProcessorWithWindowNetwork(String nodeName,
                                                  String hostname, int port, Supplier<R> accumulatedResultDefaultValue,
                                                  BiFunction<R, T, R> aggregatorFunction,
                                                  String nextNodeName,
                                                  Class<R> accumulatedResultClassType, Class<T> inputClassType, Window<T> window) {
        super(nodeName, hostname, port);
        this.accumulatedResultDefaultValue = accumulatedResultDefaultValue;
        this.aggregatorFunction = aggregatorFunction;
        this.nextNodeName = nextNodeName;
        this.accumulatedResultClassType = accumulatedResultClassType;
        this.inputClassType = inputClassType;
        this.window = window;
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
    }

    @Override
    protected void handleConnection(Socket socket) {
        try {
            T inputData = receiveData(socket, inputClassType);
            window.add(inputData);
            window.trigger(items -> {
                log.info("window items: '{}'", items);

                for (T item : items) {
                    process(item);
                }

                // reset accumulated result for next window
                accumulatedResult = accumulatedResultDefaultValue.get();
            });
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

            accumulatedResult = aggregatorFunction.apply(accumulatedResult, t);

            // Send processed result to the next node
            try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                sendData(nextSocket, accumulatedResult);
            } catch (IOException ex) {
                throw new UncheckedIOException(ex);
            }
            elementsToProcess.poll();

        }
    }

    @Override
    public void snapshotState() {
        CheckpointManager.getInstance().saveCheckpoint(nodeName(), "accumulatedResult", accumulatedResult);
    }

    @Override
    protected void loadState(Map<String, Object> stateByLabels) {
        Object accumulatedResultValue = stateByLabels.get("accumulatedResult");

        if (accumulatedResultValue != null
                && accumulatedResultClassType.isAssignableFrom(accumulatedResultValue.getClass())) {
            accumulatedResult = (R) accumulatedResultValue;
        } else {
            accumulatedResult = accumulatedResultDefaultValue.get();
        }
    }

    @Override
    public void process(T elem) {
        elementsToProcess.add(elem);
    }
}
