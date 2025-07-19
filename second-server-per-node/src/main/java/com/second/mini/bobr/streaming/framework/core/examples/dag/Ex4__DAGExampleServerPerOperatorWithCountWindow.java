package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessorWithWindowNetwork;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSinkNetwork;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSourceNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import com.second.mini.bobr.streaming.framework.core.window.CountWindow;

import java.util.Arrays;
import java.util.List;

public class Ex4__DAGExampleServerPerOperatorWithCountWindow {

    public static void main(String[] args) {

        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5, 6);

        // Create nodes
        DAGStreamSourceNetwork<Integer> source = new DAGStreamSourceNetwork<>(
                "source", data, "processor",
                "localhost", 9000
        );

        CountWindow<Integer> countWindow = new CountWindow<>(3); // Create a count window of size 3

        DAGMapProcessorWithWindowNetwork<Integer, String> processor = new DAGMapProcessorWithWindowNetwork<Integer, String>("processor",
                "localhost", 9001,
                (Integer x) -> "Number: " + x, Integer.class,
                countWindow,
                "sink"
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
    }
}
