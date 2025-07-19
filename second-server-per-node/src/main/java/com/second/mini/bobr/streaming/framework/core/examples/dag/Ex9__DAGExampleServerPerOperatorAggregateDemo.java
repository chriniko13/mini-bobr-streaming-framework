package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.processor.aggregate.DAGAggregateProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.connect.DAGConnectProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.filter.DAGFilterProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.flatMap.DAGFlatMapProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSinkNetwork;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSourceNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;

import java.util.Arrays;
import java.util.List;

public class Ex9__DAGExampleServerPerOperatorAggregateDemo {

    public static void main(String[] args) {


        List<Integer> data1 = Arrays.asList(1, 2, 3, 4, 5);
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
                "filterOperator"
        );


        DAGFilterProcessorNetwork<String> filterOperator = new DAGFilterProcessorNetwork<>(
                "filterOperator", "localhost", 9003,
                t -> {
                    return !"CONNECTED: (1->a)".equals(t);
                },
                String.class,
                "processor"
        );


        DAGMapProcessorNetwork<String, String> processor = new DAGMapProcessorNetwork<String, String>("processor",
                "localhost", 9004,
                (String x) -> x.toLowerCase(), String.class, "flatMapProcessor"
        );

        DAGFlatMapProcessorNetwork<String, String> flatMapProcessor = new DAGFlatMapProcessorNetwork<>(
                "flatMapProcessor", "localhost", 9005,
                (String x) -> {
                    return List.of(
                            x, "DUP::" + x
                    );
                },  "aggregateProcessor", String.class
        );

        DAGAggregateProcessorNetwork<String, String> aggregateProcessor = new DAGAggregateProcessorNetwork<>(
                "aggregateProcessor", "localhost", 9006,
                () -> "",
                (acc, elem) -> acc + "{" + elem + "}",
                "sink",
                String.class, String.class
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
        manager.addNode("filterOperator", filterOperator);
        manager.addNode("processor", processor);
        manager.addNode("flatMapProcessor", flatMapProcessor);
        manager.addNode("aggregateProcessor", aggregateProcessor);
        manager.addNode("sink", sink);

        //manager.enableCheckpointing(3000);

        // Execute the DAG
        manager.executeDAG();
    }
}
