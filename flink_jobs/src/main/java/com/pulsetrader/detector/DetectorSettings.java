package com.pulsetrader.detector;

import com.pulsetrader.common.Env;
import java.io.Serializable;

/** Detection thresholds. Defaults match pipeline/detector.py. */
public record DetectorSettings(
        /** EWMA weight of each new window; about one minute of 1s windows. */
        double baselineAlpha,
        /** Windows needed before a baseline is trusted. */
        int warmupWindows,
        double priceZ,
        double volumeZ,
        /** Smallest standard deviation used for scoring, as a fraction of the baseline. */
        double priceSdFloor,
        double volumeSdFloor,
        /** Alert when a symbol trades at this multiple of its usual rate... */
        double velocityMultiple,
        /** ...and at least this many trades per second. */
        int velocityFloor,
        /** After this many anomalous windows in a row, accept the new level as normal. */
        int rebaseWindows,
        /** An anomaly is over once this long passes without it... */
        long suppressMs,
        /** ...and one that isn't over alerts again this often. */
        long repeatMs) implements Serializable {

    public static final DetectorSettings DEFAULTS =
            new DetectorSettings(0.033, 20, 3.0, 2.5, 0.0005, 0.20, 3.0, 200, 60, 10_000, 60_000);

    /** Read in main() and shipped with the job, so every task uses the same values. */
    public static DetectorSettings fromEnv() {
        DetectorSettings d = DEFAULTS;
        return new DetectorSettings(
                Env.getDouble("BASELINE_ALPHA", d.baselineAlpha),
                Env.getInt("WARMUP_WINDOWS", d.warmupWindows),
                Env.getDouble("PRICE_Z", d.priceZ),
                Env.getDouble("VOLUME_Z", d.volumeZ),
                Env.getDouble("PRICE_SD_FLOOR", d.priceSdFloor),
                Env.getDouble("VOLUME_SD_FLOOR", d.volumeSdFloor),
                Env.getDouble("VELOCITY_MULT", d.velocityMultiple),
                Env.getInt("VELOCITY_FLOOR", d.velocityFloor),
                Env.getInt("REBASE_WINDOWS", d.rebaseWindows),
                Env.getInt("SUPPRESS_MS", (int) d.suppressMs),
                Env.getInt("REPEAT_MS", (int) d.repeatMs));
    }
}
