package com.pulsetrader.detector;

/** Recent normal behaviour of one measurement: an EWMA mean and variance. Flink POJO. */
public class Baseline {
    public long windows;
    public double mean;
    public double variance;
    /** Length of the anomaly in progress, in windows, and the level it is at. */
    public int anomalousRun;
    public double shiftedMean;
    public double shiftedVariance;

    /** Standard deviations from the mean, treating the deviation as at least {@code sdFloor} x mean. */
    double z(double value, double sdFloor) {
        double sd = Math.max(Math.sqrt(variance), sdFloor * Math.abs(mean));
        return windows == 0 || sd <= 0 ? 0 : (value - mean) / sd;
    }

    /**
     * Learns from a normal window. Anomalous ones are left out so they can't hide the
     * next anomaly, unless they persist: then the level they are at is the new normal.
     */
    void observe(double value, boolean anomalous, DetectorSettings settings) {
        double alpha = settings.baselineAlpha();
        if (!anomalous) {
            anomalousRun = 0;
            variance = windows == 0 ? 0 : nextVariance(variance, value - mean, alpha);
            mean = windows == 0 ? value : mean + alpha * (value - mean);
            windows++;
            return;
        }
        shiftedVariance = anomalousRun == 0 ? 0 : nextVariance(shiftedVariance, value - shiftedMean, alpha);
        shiftedMean = anomalousRun == 0 ? value : shiftedMean + alpha * (value - shiftedMean);
        anomalousRun++;
        if (anomalousRun >= settings.rebaseWindows()) {
            windows = anomalousRun;
            mean = shiftedMean;
            variance = shiftedVariance;
            anomalousRun = 0;
        }
    }

    private static double nextVariance(double variance, double delta, double alpha) {
        return (1 - alpha) * (variance + alpha * delta * delta);
    }
}
