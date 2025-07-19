package com.second.mini.bobr.streaming.framework.core.processor.connect;

import com.second.mini.bobr.streaming.framework.core.checkpoint.CheckpointManager;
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
import java.util.function.BiFunction;

//  Object in DAGNodeNetwork == T1 || T2

// Important Note: one good improvement is to emit not matched elems after some expiration time.

// TODO DAGConnectProcessorNetwork with Windowing support

@Slf4j
public class DAGConnectProcessorNetwork<T1, T2, R> extends DAGNodeNetwork<Object> {

    private final BiFunction<T1, T2, R> connectFunction;

    private final ConcurrentLinkedQueue<T1> stream1Data;
    private final Class<T1> input1ClassType;

    private final ConcurrentLinkedQueue<T2> stream2Data;
    private final Class<T2> input2ClassType;


    private final String nextNodeName;

    private int pairsCreated;

    public DAGConnectProcessorNetwork(String nodeName, String hostname, int port,
                                      BiFunction<T1, T2, R> connectFunction,
                                      Class<T1> input1ClassType,
                                      Class<T2> input2ClassType,
                                      String nextNodeName) {
        super(nodeName, hostname, port);
        this.connectFunction = connectFunction;
        this.input1ClassType = input1ClassType;
        this.input2ClassType = input2ClassType;
        this.nextNodeName = nextNodeName;

        this.stream1Data = new ConcurrentLinkedQueue<>();
        this.stream2Data = new ConcurrentLinkedQueue<>();
    }

    @Override
    protected void handleConnection(Socket socket) {

        try {
            Object inputData = receiveData(socket, Object.class);
            process(inputData);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void execute() {
        while (!Thread.currentThread().isInterrupted()) {

            T1 t1;
            while (true) {
                t1 = stream1Data.poll();
                if (t1 == null) {
                    LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                } else {
                    break;
                }
            }
            log.trace("connect :: grabbed t1: {}", t1);


            T2 t2;
            while (true) {
                t2 = stream2Data.poll();
                if (t2 == null) {
                    LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                } else {
                   break;
                }
            }
            log.trace("connect :: grabbed t2: {}", t2);

            pairsCreated += 1;

            R r = connectFunction.apply(t1, t2);
            log.trace("connect => pairsCreated: '{}' => r: '{}'", pairsCreated, r);

            String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
            int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

            // Send processed result to the next node
            try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                sendData(nextSocket, r);
            } catch (IOException ex) {
                throw new UncheckedIOException(ex);
            }
        }
    }

    @Override
    public void snapshotState() {
        CheckpointManager.getInstance().saveCheckpoint(nodeName(), "pairsCreated", pairsCreated);
    }

    @Override
    protected void loadState(Map<String, Object> stateByLabels) {
        final Object pairsCreatedValue = stateByLabels.get("pairsCreated");
        if (pairsCreatedValue instanceof Integer) {
            pairsCreated = (Integer) pairsCreatedValue;
        } else  {
            pairsCreated = 0;
        }
    }

    @Override
    public void process(Object elem) {
        if (input1ClassType.isInstance(elem)) {
            stream1Data.offer(input1ClassType.cast(elem));
            return;
        }

        if (input2ClassType.isInstance(elem)) {
            stream2Data.offer(input2ClassType.cast(elem));
            return;
        }

        // Note: this should never happen.
        throw new IllegalStateException();
    }
}
