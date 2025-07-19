package com.mini.bobr.framework.operator;

import com.mini.bobr.framework.model.Person;
import com.third.mini.bobr.framework.common.operator.SinkFunction;
import lombok.extern.slf4j.Slf4j;

/**
 * A sink function that logs each Person record it receives.
 */
@Slf4j
public final class PersonLoggerSink implements SinkFunction<Person> {

    @Override
    public void write(Person value) throws Exception {
        log.info("SINK RECEIVED: {}", value);
    }

    @Override
    public void close() {
        log.info("PersonLoggerSink closed");
    }
}
