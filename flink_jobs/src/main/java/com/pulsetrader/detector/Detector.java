package com.pulsetrader.detector;

import com.pulsetrader.avro.AlertType;
import com.pulsetrader.avro.AnomalyAlert;
import com.pulsetrader.avro.Severity;
import com.pulsetrader.common.SymbolWindow;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/**
 * Scores one symbol's 1s windows against its recent history. No Flink in here.
 *
 * <p>Must behave exactly like {@code Aggregator._detect} in
 * pipeline/reference_aggregator.py; DetectorGoldenTest holds them together.
 */
public class Detector implements Serializable {
    private final DetectorSettings settings;

    public Detector(DetectorSettings settings) {
        this.settings = settings;
    }

    /** Updates {@code state} and returns any alerts to raise. Windows must come in time order. */
    public List<AnomalyAlert> inspect(SymbolWindow window, SymbolState state) {
        List<AnomalyAlert> alerts = new ArrayList<>(0);

        double price = window.stats.averagePrice();
        double priceZ = state.price.z(price, settings.priceSdFloor());
        boolean spike = ready(state.price) && Math.abs(priceZ) > settings.priceZ();
        if (spike && allowed(state.lastPriceAlert, window)) {
            state.lastPriceAlert = window.start;
            alerts.add(alert(window, AlertType.PRICE_SPIKE, Severity.HIGH, priceZ, price, state.price,
                    String.format(Locale.US, "1s average price %+.1f sigma from its recent mean", priceZ)));
        }
        state.price.observe(price, spike, settings);

        // Average trade size, not total volume, so that a burst of ordinary trades
        // is reported once, as TRADE_VELOCITY.
        double size = window.stats.averageSize();
        double sizeZ = state.volume.z(size, settings.volumeSdFloor());
        boolean surge = ready(state.volume) && sizeZ > settings.volumeZ();
        if (surge && allowed(state.lastVolumeAlert, window)) {
            state.lastVolumeAlert = window.start;
            alerts.add(alert(window, AlertType.VOLUME_SURGE, Severity.MEDIUM, sizeZ, size, state.volume,
                    String.format(Locale.US, "1s average trade size %+.1f sigma from its recent mean", sizeZ)));
        }
        state.volume.observe(size, surge, settings);

        // The z_score field carries the multiple of the usual rate for this type.
        double rate = window.stats.count;
        double usual = state.velocity.mean;
        double multiple = usual > 0 ? rate / usual : 0;
        boolean burst = ready(state.velocity)
                && rate > Math.max(settings.velocityFloor(), settings.velocityMultiple() * usual);
        if (burst && allowed(state.lastVelocityAlert, window)) {
            state.lastVelocityAlert = window.start;
            alerts.add(alert(window, AlertType.TRADE_VELOCITY, Severity.HIGH, multiple, rate, state.velocity,
                    String.format(Locale.US, "%,.0f trades/s vs about %,.0f/s normally (%.1fx)", rate, usual, multiple)));
        }
        state.velocity.observe(rate, burst, settings);
        return alerts;
    }

    private boolean ready(Baseline baseline) {
        return baseline.windows >= settings.warmupWindows();
    }

    private boolean allowed(Long lastAlert, SymbolWindow window) {
        return lastAlert == null || window.start - lastAlert >= settings.suppressMs();
    }

    private static AnomalyAlert alert(SymbolWindow window, AlertType type, Severity severity,
            double score, double observed, Baseline baseline, String description) {
        // Derived from the alert's identity, so a replay produces the same id.
        String identity = window.symbol + '|' + type + '|' + window.start;
        String id = UUID.nameUUIDFromBytes(identity.getBytes(StandardCharsets.UTF_8)).toString();
        return new AnomalyAlert(
                id, window.symbol, window.start, type, severity, score, observed, baseline.mean, description);
    }
}
