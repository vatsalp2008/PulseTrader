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
    /** Start of the newest window that was anomalous in each way, alert or not; null if none was. */
    public Long lastPriceAnomaly;
    public Long lastVolumeAnomaly;
    public Long lastVelocityAnomaly;
}
