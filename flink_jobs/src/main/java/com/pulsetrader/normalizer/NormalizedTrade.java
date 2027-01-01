package com.pulsetrader.normalizer;

import com.pulsetrader.avro.ProcessedTrade;

/** A valid trade and the raw-trades partition it came from. */
public class NormalizedTrade {
    public ProcessedTrade trade;
    public int partition;

    public NormalizedTrade() {}

    public NormalizedTrade(ProcessedTrade trade, int partition) {
        this.trade = trade;
        this.partition = partition;
    }
}
