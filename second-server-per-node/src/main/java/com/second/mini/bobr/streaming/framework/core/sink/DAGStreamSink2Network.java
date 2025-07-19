package com.second.mini.bobr.streaming.framework.core.sink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.second.mini.bobr.streaming.framework.core.message.StreamData;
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
public class DAGStreamSink2Network<K, T> extends DAGNodeNetwork<StreamData<K, T>> {

    private final ConcurrentLinkedQueue<StreamData<K, T>> elementsToProcess;
    private final BiConsumer<Logger, StreamData<K, T>> consumerLogic;

    private final Class<K> keyClass;
    private final Class<T> inputClassType;

    public DAGStreamSink2Network(String nodeName, String hostname, int port,
                                 BiConsumer<Logger, StreamData<K, T>> consumerLogic,
                                 Class<K> keyClass, Class<T> inputClassType) {
        super(nodeName, hostname, port);
        this.keyClass = keyClass;
        this.inputClassType = inputClassType;
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
        this.consumerLogic = consumerLogic;
    }

    @Override
    protected void handleConnection(Socket socket) {
        try {
            StreamData<K, T> streamData = receiveDataStreamData(socket, new TypeReference<StreamData<K, T>>() {
            });
            process(streamData);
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
    public void process(StreamData<K, T> elem) {
        elementsToProcess.add(elem);
    }

}
