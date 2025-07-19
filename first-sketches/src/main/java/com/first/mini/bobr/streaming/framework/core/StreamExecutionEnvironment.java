package com.first.mini.bobr.streaming.framework.core;


import java.util.Iterator;

public class StreamExecutionEnvironment<T, R> {

    private final StreamSource<T> source;
    private final StreamProcessor<T, R> processor;
    private final StreamSink<R> sink;

    public StreamExecutionEnvironment(StreamSource<T> source,
                                      StreamProcessor<T, R> processor,
                                      StreamSink<R> sink) {
        this.source = source;
        this.processor = processor;
        this.sink = sink;
    }


    public void execute() {

        Iterator<T> stream = source.getStream();
        while (stream.hasNext()) {
            T next = stream.next();
            R process = processor.process(next);
            sink.write(process);
        }
    }
}
