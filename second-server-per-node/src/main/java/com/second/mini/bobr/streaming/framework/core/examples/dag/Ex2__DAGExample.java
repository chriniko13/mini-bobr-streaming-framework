package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessor;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSink;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSource;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;

import java.util.Arrays;
import java.util.List;

public class Ex2__DAGExample {

    public static void main(String[] args) {

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5);

        // Create nodes
        DAGStreamSource<Integer> source = new DAGStreamSource<>(data, "processor", "source");
        DAGMapProcessor<Integer, String> processor = new DAGMapProcessor<>(x -> "Number: " + x,
                "sink", "processor");
        DAGStreamSink<String> sink = new DAGStreamSink<>((log, elem) -> {
            log.info("sink elem: {}", elem);
        }, "sink");

        // Register nodes with DAGManager
        DAGManager manager = DAGManager.getInstance();
        manager.addNode("source", source);
        manager.addNode("processor", processor);
        manager.addNode("sink", sink);

        // Execute the DAG
        manager.executeDAG();
    }
}
