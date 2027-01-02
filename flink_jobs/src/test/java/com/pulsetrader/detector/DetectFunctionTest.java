package com.pulsetrader.detector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.pulsetrader.Trades;
import com.pulsetrader.avro.AlertType;
import com.pulsetrader.avro.AnomalyAlert;
import com.pulsetrader.common.SymbolWindow;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** The detector inside Flink: keyed state, and recovery from a checkpoint. */
class DetectFunctionTest {
    private static KeyedOneInputStreamOperatorTestHarness<String, SymbolWindow, AnomalyAlert> harness()
            throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new DetectFunction(DetectorSettings.DEFAULTS)),
                window -> window.symbol, Types.STRING);
    }

    private static void warmUp(KeyedOneInputStreamOperatorTestHarness<String, SymbolWindow, AnomalyAlert> h)
            throws Exception {
        for (int second = 0; second < 30; second++) {
            h.processElement(Trades.quietWindow(second, 100), 0);
        }
        assertTrue(h.extractOutputValues().isEmpty());
    }

    @Test
    void baselineAndSuppressionSurviveRecovery() throws Exception {
        OperatorSubtaskState checkpoint;
        String firstId;
        try (var before = harness()) {
            before.open();
            warmUp(before);
            before.processElement(Trades.quietWindow(30, 105), 0);
            firstId = before.extractOutputValues().get(0).getAlertId();
            checkpoint = before.snapshot(1, 1);
        }
        try (var after = harness()) {
            after.initializeState(checkpoint);
            after.open();
            after.processElement(Trades.quietWindow(35, 105), 0); // within 10s: suppressed
            assertTrue(after.extractOutputValues().isEmpty());
            after.processElement(Trades.quietWindow(41, 105), 0); // within 10s of that: still the same one
            assertTrue(after.extractOutputValues().isEmpty());
            after.processElement(Trades.quietWindow(52, 105), 0); // baseline was kept, so still a spike
            List<AnomalyAlert> alerts = after.extractOutputValues();
            assertEquals(1, alerts.size());
            assertEquals(AlertType.PRICE_SPIKE, alerts.get(0).getAlertType());
            assertNotEquals(firstId, alerts.get(0).getAlertId());
        }
    }

    @Test
    void replayedAlertKeepsItsId() throws Exception {
        String[] ids = new String[2];
        for (int run = 0; run < 2; run++) {
            try (var h = harness()) {
                h.open();
                warmUp(h);
                h.processElement(Trades.quietWindow(30, 105), 0);
                ids[run] = h.extractOutputValues().get(0).getAlertId();
            }
        }
        assertEquals(ids[0], ids[1]);
    }

    @Test
    void anomalyThatIsNotOverAlertsAgainAfterAMinute() throws Exception {
        try (var h = harness()) {
            h.open();
            warmUp(h);
            for (int second = 30; second < 150; second++) {
                h.processElement(Trades.quietWindow(second, second % 5 == 0 ? 105 : 100), 0);
            }
            assertEquals(List.of(30, 90), h.extractOutputValues().stream()
                    .map(alert -> (int) (alert.getTimestamp() - Trades.T0) / 1000).toList());
        }
    }

    @Test
    void lastingPriceChangeBecomesTheNewNormal() throws Exception {
        try (var h = harness()) {
            h.open();
            warmUp(h);
            for (int second = 30; second < 150; second++) {
                h.processElement(Trades.quietWindow(second, 110), 0);
            }
            assertEquals(1, h.extractOutputValues().size());
        }
    }
}
