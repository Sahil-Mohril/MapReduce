package com.mapreduce.api;

import java.util.List;

public interface Reducer<KIN, VIN, KOUT, VOUT> {

    void reduce(KIN key, List<VIN> values, Context<KOUT, VOUT> context);
}
