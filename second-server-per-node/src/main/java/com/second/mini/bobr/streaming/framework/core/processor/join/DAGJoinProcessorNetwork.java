package com.second.mini.bobr.streaming.framework.core.processor.join;

import com.fasterxml.jackson.core.type.TypeReference;
import com.second.mini.bobr.streaming.framework.core.checkpoint.CheckpointManager;
import com.second.mini.bobr.streaming.framework.core.message.StreamData;
import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiFunction;


// Note: In this implementation,
//       we'll focus on a basic join operator that joins two streams using a common key or condition.
@Slf4j
public class DAGJoinProcessorNetwork<K, V1, V2, R> extends DAGNodeNetwork<StreamData<K, ?>> {


    private ConcurrentHashMap<K, V1> stream1Buffer;
    private ConcurrentHashMap<K, V2> stream2Buffer;

    private final BiFunction<V1, V2, R> joinFunction;

    private final Class<V1> v1Clazz;
    private final Class<V2> v2Clazz;

    private final ConcurrentLinkedQueue<K> keysReceivedInOrder;

    private final String nextNodeName;

    public DAGJoinProcessorNetwork(String nodeName, String hostname, int port,
                                   BiFunction<V1, V2, R> joinFunction,
                                   Class<V1> v1Clazz, Class<V2> v2Clazz,
                                   String nextNodeName) {
        super(nodeName, hostname, port);
        this.stream1Buffer = new ConcurrentHashMap<>();
        this.stream2Buffer = new ConcurrentHashMap<>();
        this.joinFunction = joinFunction;
        this.v1Clazz = v1Clazz;
        this.v2Clazz = v2Clazz;
        this.keysReceivedInOrder = new ConcurrentLinkedQueue<>();
        this.nextNodeName = nextNodeName;
    }

    @Override
    protected void handleConnection(Socket socket) {
        try {
            StreamData<K, ?> inputData = receiveDataStreamData(socket, new TypeReference<StreamData<K, Object>>() {});
            process(inputData);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected void execute() {

        while (!Thread.currentThread().isInterrupted()) {

            K k = keysReceivedInOrder.poll();
            if (k == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }


            if (stream1Buffer.containsKey(k)
                    && stream2Buffer.containsKey(k)) {

                V1 v1 = stream1Buffer.get(k);
                V2 v2 = stream2Buffer.get(k);

                R r = joinFunction.apply(v1, v2);

                StreamData<K, R> toEmit = new StreamData<>(k, r);

                String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
                int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

                // Send processed result to the next node
                try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                    sendData(nextSocket, toEmit);
                    stream1Buffer.remove(k);
                    stream2Buffer.remove(k);
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }

            } else {
                // Note: as there was not a match, we add the picked k
                //       to the tail of the queue so to eventually retry...
                keysReceivedInOrder.add(k);

            }
        }
    }

    @Override
    public void snapshotState() {
        CheckpointManager.getInstance().saveCheckpoint(nodeName(), "stream1Buffer", stream1Buffer);
        CheckpointManager.getInstance().saveCheckpoint(nodeName(), "stream2Buffer", stream2Buffer);
    }

    @Override
    @SuppressWarnings("unchecked")
    protected void loadState(Map<String, Object> stateByLabels) {
        Object stream1Buffer1Value = stateByLabels.get("stream1Buffer");
        if (stream1Buffer1Value != null) {
            stream1Buffer = (ConcurrentHashMap<K, V1>) stream1Buffer1Value;
        }


        Object stream2Buffer1Value = stateByLabels.get("stream2Buffer");
        if (stream2Buffer1Value != null) {
            stream2Buffer = (ConcurrentHashMap<K, V2>) stream1Buffer1Value;
        }
    }

    @Override
    public void process(StreamData<K, ?> elem) {

        Object value = elem.getValue();
        Class<?> valueClass = value.getClass();

        if (v1Clazz.isAssignableFrom(valueClass)) {
            @SuppressWarnings("unchecked")
            StreamData<K, V1> t = (StreamData<K, V1>) elem;
            stream1Buffer.put(t.getKey(), t.getValue());
            keysReceivedInOrder.add(t.getKey());
            return;
        }

        if (v2Clazz.isAssignableFrom(valueClass)) {
            @SuppressWarnings("unchecked")
            StreamData<K, V2> t = (StreamData<K, V2>) elem;
            stream2Buffer.put(t.getKey(), t.getValue());
            keysReceivedInOrder.add(t.getKey());
            return;
        }

        throw new IllegalStateException();
    }
}
