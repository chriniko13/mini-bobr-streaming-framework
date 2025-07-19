package com.second.mini.bobr.streaming.framework.core.examples.dag;

import com.second.mini.bobr.streaming.framework.core.message.StreamData;
import com.second.mini.bobr.streaming.framework.core.processor.join.DAGJoinProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.processor.map.DAGMapProcessor2Network;
import com.second.mini.bobr.streaming.framework.core.processor.partition.DAGPartitionByProcessorNetwork;
import com.second.mini.bobr.streaming.framework.core.sink.DAGStreamSink2Network;
import com.second.mini.bobr.streaming.framework.core.source.DAGStreamSourceNetwork;
import com.second.mini.bobr.streaming.framework.core.topology.DAGManager;

import java.util.Arrays;
import java.util.List;

public class Ex12__DAGExampleServerPerOperatorPartitionByDemo {

    public static void main(String[] args) {


        List<StreamData<String, Integer>> data1 = Arrays.asList(
                new StreamData<>("k1", 1),
                new StreamData<>("k2", 2),
                new StreamData<>("k3", 3),
                new StreamData<>("k4", 4),
                new StreamData<>("k5", 5)
        );

        List<StreamData<String, Double>> data2 = Arrays.asList(
                new StreamData<>("k1", 110.5D),
                new StreamData<>("k2", 210.5D),
                new StreamData<>("k3", 310.5D),
                new StreamData<>("k4", 410.5D),
                new StreamData<>("k5", 510.5D)
        );


        // Create nodes
        DAGStreamSourceNetwork<StreamData<String, Integer>> source1 = new DAGStreamSourceNetwork<>(
                "source1", data1, "joinOperator",
                "localhost", 9000
        );

        DAGStreamSourceNetwork<StreamData<String, Double>> source2 = new DAGStreamSourceNetwork<>(
                "source2", data2, "joinOperator",
                "localhost", 9001
        );


        DAGJoinProcessorNetwork<String, Integer, Double, String> joinProcessor = new DAGJoinProcessorNetwork<>(
                "joinOperator", "localhost", 9002,
                (anInteger, aDouble) -> {
                    return anInteger + "---" + aDouble;
                },
                Integer.class, Double.class,
                "processor"
        );


        DAGMapProcessor2Network<String, String, String> processor
                = new DAGMapProcessor2Network<>("processor",
                "localhost", 9004,
                s -> "$$$" + s, String.class, String.class,
                "partitionByProcessor"
        );

        DAGPartitionByProcessorNetwork<String, String, String> partitionByProcessor
                = new DAGPartitionByProcessorNetwork<>("partitionByProcessor",
                "localhost", 9005, 10, "sink");


        DAGStreamSink2Network<String, String> sink = new DAGStreamSink2Network<>("sink",
                "localhost", 9007,
                (log, elem) -> log.info("sink elem: {}", elem), String.class, String.class
        );

        // Register nodes with DAGManager
        DAGManager manager = DAGManager.getInstance();
        manager.addNode("source1", source1);
        manager.addNode("source2", source2);
        manager.addNode("joinOperator", joinProcessor);
        //
        manager.addNode("processor", processor);
        manager.addNode("partitionByProcessor", partitionByProcessor);
        //
        manager.addNode("sink", sink);

        //manager.enableCheckpointing(3000);

        // Execute the DAG
        manager.executeDAG();
    }
}
