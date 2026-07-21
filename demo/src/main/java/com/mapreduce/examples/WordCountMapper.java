package com.mapreduce.examples;

import com.mapreduce.api.Context;
import com.mapreduce.api.Mapper;

/**
 * Classic word-count Mapper.
 *
 * <p>Input:  (Long byteOffset, String line)
 * <p>Output: (String word, String "1") for every whitespace-separated token
 *
 * <p>Usage – pass this class name to the Coordinator:
 * <pre>
 *   com.mapreduce.examples.WordCountMapper
 * </pre>
 */
public final class WordCountMapper implements Mapper<Long, String, String, String> {

    @Override
    public void map(Long byteOffset, String line, Context<String, String> context) {
        String[] tokens = line.toLowerCase().split("[^a-zA-Z0-9']+");
        for (String token : tokens) {
            if (!token.isBlank()) {
                context.emit(token, "1");
            }
        }
    }
}
