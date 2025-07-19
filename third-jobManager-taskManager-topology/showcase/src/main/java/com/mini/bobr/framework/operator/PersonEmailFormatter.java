package com.mini.bobr.framework.operator;

import com.mini.bobr.framework.model.Person;
import com.third.mini.bobr.framework.common.operator.MapFunction;
import lombok.extern.slf4j.Slf4j;

/**
 * A map function that formats a Person's email address to be more professional.
 */
@Slf4j
public final class PersonEmailFormatter implements MapFunction<Person, Person> {

    @Override
    public Person map(Person value) {
        log.info("Formatting email for: {}", value.getName());
        
        // Create a new person with a formatted email
        Person formatted = new Person(
            value.getName(),
            value.getAge(),
            value.getName().toLowerCase().replace(" ", ".") + "@company.com"
        );
        
        log.info("Formatted email: {} -> {}", value.getEmail(), formatted.getEmail());
        return formatted;
    }
}
