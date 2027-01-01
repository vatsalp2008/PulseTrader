package com.pulsetrader.normalizer;

import com.pulsetrader.avro.TradeEvent;

/** One raw-trades message: either a decoded trade or the reason it couldn't be decoded. */
public class SourceRecord {
    /** Null when decoding failed. */
    public TradeEvent trade;
    /** Null when decoding succeeded. */
    public String decodeError;
    public byte[] payload;
    public String topic;
    public int partition;
    public long offset;
}
