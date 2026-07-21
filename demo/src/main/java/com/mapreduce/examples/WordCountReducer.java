package com.mapreduce.examples;

import com.mapreduce.api.Context;
import com.mapreduce.api.Reducer;

import java.util.List;

/**
 * Classic word-count Reducer. Pairs with {@link WordCountMapper}.
 *
 * <p>
 * Input: (String word, List&lt;String&gt; ["1","1","1",...])
 * <p>
 * Output: (String word, String totalCount)
 *
 * <p>
 * Every value emitted by {@link WordCountMapper} is the literal string
 * {@code "1"} — one per occurrence of the word. Summing the list length (or
 * the parsed integer values, equivalently) gives the total occurrence count
 * for that word across the entire input file.
 *
 * <p>
 * Usage – pass this class name to the Coordinator as the reducer class:
 * 
 * <pre>
 * com.mapreduce.examples.WordCountReducer
 * </pre>
 */
public final class WordCountReducer implements Reducer<String, String, String, String> {

    @Override
    public void reduce(String word, List<String> values, Context<String, String> context) {
        long count = 0;
        for (String v : values) {
            count += Long.parseLong(v);
        }
        context.emit(word, Long.toString(count));
    }
}
