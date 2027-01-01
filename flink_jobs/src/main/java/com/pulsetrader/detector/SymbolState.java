package com.pulsetrader.detector;

/** Everything the detector remembers about one symbol. Kept in checkpointed Flink state. */
public class SymbolState {
    public Baseline price = new Baseline();
    public Baseline volume = new Baseline();
    public Baseline velocity = new Baseline();
    /** Start of the window that last raised each alert type; null if none has. */
    public Long lastPriceAlert;
    public Long lastVolumeAlert;
    public Long lastVelocityAlert;
}
