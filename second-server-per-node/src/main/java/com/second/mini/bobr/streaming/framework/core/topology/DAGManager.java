package com.second.mini.bobr.streaming.framework.core.topology;

import com.second.mini.bobr.streaming.framework.core.checkpoint.CheckpointManager;
import com.second.mini.bobr.streaming.framework.core.checkpoint.PeriodicCheckpointTrigger;
import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;

import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class DAGManager {

    private static DAGManager instance;

    private final ExecutorService workersPool;
    private final List<Future<?>> runningTasks;
    private final Map<String, DAGNode<?>> nodesByNames = new HashMap<>();

    private PeriodicCheckpointTrigger periodicCheckpointTrigger;

    public DAGManager() {
        workersPool = Executors.newFixedThreadPool(10, new ThreadFactory() {
            private final AtomicInteger idx = new AtomicInteger(0);

            @Override
            public Thread newThread(Runnable r) {
                Thread thread = new Thread(r);
                thread.setName("streaming-worker-" + idx.incrementAndGet());
                return thread;
            }
        });
        runningTasks = new LinkedList<>();
    }

    public synchronized static DAGManager getInstance() {
        if (instance == null) {
            instance = new DAGManager();
        }
        return instance;
    }

    public void addNode(String name, DAGNode<?> node) {
        nodesByNames.put(name, node);
    }

    public DAGNode<?> getNode(String name) {
        return nodesByNames.get(name);
    }

    public void executeDAG() {
        // Schedule the execution of the nodes in the DAG
        for (final DAGNode<?> node : nodesByNames.values()) {

            // LIFECYCLE CALL :: open
            node.open();

            // LIFECYCLE CALL :: loadState (checkpointing)
            if (periodicCheckpointTrigger != null) {
                final Map<String, Object> loadedState
                        = CheckpointManager.getInstance().loadCheckpoint(node.nodeName());
                node.loadState(loadedState);
            }

            // LIFECYCLE CALL :: execute
            Future<?> f = workersPool.submit(node::execute);
            runningTasks.add(f);
        }
    }

    // TODO fix it...does not work at the moment..
    public void shutdownDAG() {

        for (DAGNode<?> node : nodesByNames.values()) {
            // LIFECYCLE CALL :: close
            node.close();
        }

        for (Future<?> runningTask : runningTasks) {
            runningTask.cancel(true);
        }

    }

    public void enableCheckpointing(long checkpointIntervalInMs) {
        Collection<DAGNode<?>> nodes = nodesByNames.values();

        List<DAGNodeNetwork<?>> networkNodes = new ArrayList<>(nodes.size());

        nodes.forEach(n -> {
            if (n instanceof DAGNodeNetwork) {
                networkNodes.add((DAGNodeNetwork<?>) n);
            }
        });

        periodicCheckpointTrigger
                = new PeriodicCheckpointTrigger(checkpointIntervalInMs, networkNodes);
    }
}
