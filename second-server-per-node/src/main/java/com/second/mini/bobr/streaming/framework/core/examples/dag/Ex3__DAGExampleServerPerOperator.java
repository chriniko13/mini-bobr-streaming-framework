package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSinkNetwork;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSourceNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.List;

@Slf4j
public class Ex3__DAGExampleServerPerOperator {

    public static void main(String[] args) {

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5);

        // Create nodes
        DAGStreamSourceNetwork<Integer> source = new DAGStreamSourceNetwork<>(
                "source", data, "processor",
                "localhost", 9000
        );

        DAGMapProcessorNetwork<Integer, String> processor = new DAGMapProcessorNetwork<Integer, String>("processor",
               "localhost", 9001,
                (Integer x) -> "Number: " + x, Integer.class, "sink"
        );


        DAGStreamSinkNetwork<String> sink = new DAGStreamSinkNetwork<>("sink",
                "localhost", 9002,
                (log, elem) -> log.info("sink elem: {}", elem), String.class
        );

        // Register nodes with DAGManager
        DAGManager manager = DAGManager.getInstance();
        manager.addNode("source", source);
        manager.addNode("processor", processor);
        manager.addNode("sink", sink);

        // Execute the DAG
        manager.executeDAG();


        try {
            Thread.sleep(6_000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        log.info("time to shutdown...");
        manager.shutdownDAG();
    }
}
