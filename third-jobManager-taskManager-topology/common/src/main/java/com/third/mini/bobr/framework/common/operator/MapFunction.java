package com.third.mini.bobr.framework.common.operator;

/**
 * Interface for map operators that transform one element into another.
 */
public interface MapFunction<T, O> extends Operator<T, O> {
    /**
     * The mapping method. Takes an element from the input and transforms it into exactly one element.
     */
    O map(T value) throws Exception;

    @Override
    default void process(T value, Output<O> output) throws Exception {
        O o = map(value);
        output.collect(o);
    }

}
