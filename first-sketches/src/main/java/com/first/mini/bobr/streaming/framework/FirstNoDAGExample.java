package com.first.mini.bobr.streaming.framework;


import com.first.mini.bobr.streaming.framework.core.*;

import java.util.Arrays;
import java.util.List;

public class FirstNoDAGExample {

    public static void main(String[] args) {
        List<Integer> data = Arrays.asList(1, 2, 3, 4, 5);

        StreamSource<Integer> source = new ListStreamSource<>(data);
        StreamProcessor<Integer, String> processor = new MapProcessor<>(x -> "Number: " + x);
        StreamSink<String> sink = new ConsoleSink<>();

        StreamExecutionEnvironment<Integer, String> env = new StreamExecutionEnvironment<>(source, processor, sink);
        env.execute();
    }
}
