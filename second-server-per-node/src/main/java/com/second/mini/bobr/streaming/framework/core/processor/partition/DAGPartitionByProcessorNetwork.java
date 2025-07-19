package com.second.mini.bobr.streaming.framework.core.processor.partition;

import com.fasterxml.jackson.core.type.TypeReference;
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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.LockSupport;

@Slf4j
public class DAGPartitionByProcessorNetwork<K, T, R> extends DAGNodeNetwork<StreamData<K, T>> {

    private final int numberOfPartitions;       // Number of partitions (parallelism level)
    private final ConcurrentHashMap<Integer, ExecutorService> partitionThreads; // Thread pools for each partition

    private final ConcurrentLinkedQueue<StreamData<K, T>> elementsToProcess;

    private final String nextNodeName;

    public DAGPartitionByProcessorNetwork(String nodeName, String hostname,
                                          int port, int numberOfPartitions, String nextNodeName) {
        super(nodeName, hostname, port);
        this.numberOfPartitions = numberOfPartitions;
        this.nextNodeName = nextNodeName;
        this.partitionThreads = new ConcurrentHashMap<>();
        this.elementsToProcess = new ConcurrentLinkedQueue<>();
    }


    @Override
    public void close() {
        super.close();
        partitionThreads
                .values()
                .forEach(ExecutorService::shutdown);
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
    protected void execute() {

        while (!Thread.currentThread().isInterrupted()) {

            final StreamData<K, T> t = elementsToProcess.peek();
            if (t == null) {
                LockSupport.parkNanos(Duration.ofMillis(50).toNanos());
                continue;
            }

            final K key = t.getKey();

            final int partitionIndex = Math.abs(key.hashCode() % numberOfPartitions); // Determine the partition index
            log.info("PARTITION INDEX: " + partitionIndex + " FOR KEY: "
                    + key + ", KEY.HASH_CODE: " + key.hashCode()
            );

            final ExecutorService workerPool = partitionThreads.compute(partitionIndex, (_k, v) -> {
                if (v == null) {
                    v = Executors.newFixedThreadPool(1); // Create one thread per partition
                }
                return v;
            });


            workerPool.submit(() -> {
                final String nextNodeAddress = DAGManager.getInstance().getNode(nextNodeName).getAddress();
                final int nextNodePort = DAGManager.getInstance().getNode(nextNodeName).getPort();

                // Send processed result to the next node
                try (Socket nextSocket = new Socket(nextNodeAddress, nextNodePort)) {
                    sendData(nextSocket, t);
                } catch (IOException ex) {
                    throw new UncheckedIOException(ex);
                }
            });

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
