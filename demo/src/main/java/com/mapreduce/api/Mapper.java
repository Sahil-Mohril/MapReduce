package com.mapreduce.api;

public interface Mapper<KIN, VIN, KOUT, VOUT> {

    /**
     * Process a single input record.
     *
     * @param key     the input key (byte offset of the line within the split)
     * @param value   the input value (the line text, without the trailing newline)
     * @param context the output collector – call {@link Context#emit} to produce
     *                intermediate key-value pairs
     */
    void map(KIN key, VIN value, Context<KOUT, VOUT> context);
}
