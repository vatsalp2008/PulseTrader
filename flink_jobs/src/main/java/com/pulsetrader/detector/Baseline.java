package com.pulsetrader.detector;

/** Recent normal behaviour of one measurement: an EWMA mean and variance. Flink POJO. */
public class Baseline {
    public long windows;
    public double mean;
    public double variance;
    public int anomalousRun;

    /** Standard deviations from the mean, treating the deviation as at least {@code sdFloor} x mean. */
    double z(double value, double sdFloor) {
        double sd = Math.max(Math.sqrt(variance), sdFloor * Math.abs(mean));
        return windows == 0 || sd <= 0 ? 0 : (value - mean) / sd;
    }

    /**
     * Learns from a normal window. Anomalous ones are left out so they can't hide the
     * next anomaly, unless they persist: then this is the new normal, and we start over.
     */
    void observe(double value, boolean anomalous, DetectorSettings settings) {
        if (anomalous && ++anomalousRun < settings.rebaseWindows()) {
            return;
        }
        if (anomalous) {
            windows = 0;
        }
        anomalousRun = 0;
        if (windows == 0) {
            mean = value;
            variance = 0;
        } else {
            double alpha = settings.baselineAlpha();
            double delta = value - mean;
            mean += alpha * delta;
            variance = (1 - alpha) * (variance + alpha * delta * delta);
        }
        windows++;
    }
}
