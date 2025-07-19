package com.third.mini.bobr.framework.common.serialization;

import com.third.mini.bobr.framework.common.operator.Operator;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

/**
 * Utility class for serializing and deserializing operators.
 */
public final class OperatorSerializationUtils {

    private OperatorSerializationUtils() {
        // no-op
    }


    /**
     * Serializes an operator to a byte array.
     */
    public static <T> byte[] serializeOperator(Operator<?, T> operator) throws IOException {
        if (operator == null) {
            throw new IllegalArgumentException("Operator provided is null!");
        }
        
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(operator);
            return bos.toByteArray();
        }
    }
    
    /**
     * Deserializes an operator from a byte array.
     */
    @SuppressWarnings("unchecked")
    public static <T, R> Operator<T, R> deserializeOperator(byte[] bytes) 
            throws IOException, ClassNotFoundException {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(bytes);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (Operator<T, R>) ois.readObject();
        }
    }
}
