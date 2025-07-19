package com.mini.bobr.framework.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * A simple data model representing a person with name and age.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public final class Person implements Serializable {

    private String name;
    private int age;
    private String email;

    @Override
    public String toString() {
        return String.format("Person{name='%s', age=%d, email='%s'}", name, age, email);
    }
}
