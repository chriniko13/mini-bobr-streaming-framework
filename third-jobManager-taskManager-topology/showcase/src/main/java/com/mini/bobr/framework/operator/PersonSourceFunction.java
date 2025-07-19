package com.mini.bobr.framework.operator;

import com.mini.bobr.framework.model.Person;
import com.third.mini.bobr.framework.common.operator.SourceFunction;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A source function that generates a fixed list of Person records.
 */
@Slf4j
public final class PersonSourceFunction implements SourceFunction<Person> {

    private static final List<Person> PEOPLE = List.of(
        new Person("Alice", 30, "alice@example.com"),
        new Person("Bob", 25, "bob@example.com"),
        new Person("Charlie", 35, "charlie@example.com")
    );

    private volatile boolean isRunning = true;
    private final AtomicInteger counter = new AtomicInteger(0);

    @Override
    public void run(SourceContext<Person> ctx) throws Exception {
        log.info("Starting PersonSourceFunction");
        
        while (isRunning && counter.get() < PEOPLE.size()) {
            synchronized (ctx.getCheckpointLock()) {
                Person person = PEOPLE.get(counter.getAndIncrement());
                log.info("Emitting person: {}", person);
                ctx.collect(person);
            }
            
            // Simulate some processing time
            Thread.sleep(1000);
        }
        
        log.info("PersonSourceFunction completed");
    }

    @Override
    public void cancel() {
        isRunning = false;
        log.info("PersonSourceFunction cancelled");
    }

}
