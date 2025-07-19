package com.second.mini.bobr.streaming.framework.core.checkpoint;

import com.second.mini.bobr.streaming.framework.core.network.DAGNodeNetwork;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Timer;
import java.util.TimerTask;

@Slf4j
public class PeriodicCheckpointTrigger {

    private final long interval;
    private final List<DAGNodeNetwork<?>> nodes;

    public PeriodicCheckpointTrigger(long interval, List<DAGNodeNetwork<?>> nodes) {
        this.interval = interval;
        this.nodes = nodes;

        Timer timer = new Timer();
        timer.schedule(new TimerTask() {
            @Override
            public void run() {
                for (DAGNodeNetwork<?> node : nodes) {
                    try {
                        node.snapshotState();
                    } catch (Exception e) {
                        log.error("error occurred during snapshotState for node with id: '{}', error: '{}'",
                                node.nodeName(), e.getCause(), e
                        );
                        // Note: embrace failure, do not let the failure in one node snapshot operation to
                        //       stall the others.
                    }
                }

            }
        }, interval, interval);
    }
}
