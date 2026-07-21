package com.mapreduce.api;

public interface Context<K, V> {

    void emit(K key, V value);
}
