package com.second.mini.bobr.streaming.framework.core.message;

import lombok.*;

@NoArgsConstructor
@AllArgsConstructor
@Getter
@Setter
@ToString
@EqualsAndHashCode(onlyExplicitlyIncluded = true)
public class StreamData<K, V> {

    @EqualsAndHashCode.Include
    private K key;

    @EqualsAndHashCode.Include
    private V value;
}
