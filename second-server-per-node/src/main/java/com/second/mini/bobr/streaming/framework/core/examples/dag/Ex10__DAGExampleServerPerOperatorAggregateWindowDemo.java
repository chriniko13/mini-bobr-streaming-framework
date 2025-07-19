package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.processor.aggregate.DAGAggregateProcessorWithWindowNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.connect.DAGConnectProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSinkNetwork;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSourceNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;
import com.second.mini.bobr.streaming.framework.core.window.CountWindow;

import java.util.Arrays;
import java.util.List;

public class Ex10__DAGExampleServerPerOperatorAggregateWindowDemo {

    public static void main(String[] args) {


        List<Integer> data1 = Arrays.asList(1, 2, 3, 4, 5, 6);
        List<String> data2 = Arrays.asList("a", "b", "c", "d", "e", "f");


        // Create nodes
        DAGStreamSourceNetwork<Integer> source1 = new DAGStreamSourceNetwork<>(
                "source1", data1, "connectProcessor",
                "localhost", 9000
        );

        DAGStreamSourceNetwork<String> source2 = new DAGStreamSourceNetwork<>(
                "source2", data2, "connectProcessor",
                "localhost", 9001
        );


        DAGConnectProcessorNetwork<Integer, String, String> connectOperator = new DAGConnectProcessorNetwork<>(
                "connectProcessor", "localhost", 9002,
                (Integer elem1, String elem2) -> "CONNECTED: (" + elem1 + "->" + elem2 + ")",
                Integer.class, String.class,
                "processor"
        );


        DAGMapProcessorNetwork<String, String> processor = new DAGMapProcessorNetwork<String, String>("processor",
                "localhost", 9004,
                (String x) -> x.toLowerCase(), String.class, "aggregateProcessor"
        );


        DAGAggregateProcessorWithWindowNetwork<String, String> aggregateProcessor = new DAGAggregateProcessorWithWindowNetwork<>(
                "aggregateProcessor", "localhost", 9006,
                () -> "",
                (acc, elem) -> acc + "{" + elem + "}",
                "sink",
                String.class, String.class,
                new CountWindow<>(3)
        );


        DAGStreamSinkNetwork<String> sink = new DAGStreamSinkNetwork<>("sink",
                "localhost", 9007,
                (log, elem) -> log.info("sink elem: {}", elem), String.class
        );

        // Register nodes with DAGManager
        DAGManager manager = DAGManager.getInstance();
        manager.addNode("source1", source1);
        manager.addNode("source2", source2);
        manager.addNode("connectProcessor", connectOperator);
        manager.addNode("processor", processor);
        manager.addNode("aggregateProcessor", aggregateProcessor);
        manager.addNode("sink", sink);

        //manager.enableCheckpointing(3000);

        // Execute the DAG
        manager.executeDAG();
    }
}
