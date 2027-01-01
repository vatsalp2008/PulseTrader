package com.pulsetrader.detector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.pulsetrader.Trades;
import com.pulsetrader.avro.AnomalyAlert;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The Java detector must raise exactly the alerts the Python reference raised. */
class DetectorGoldenTest {
    private static final double ROUNDING = 1e-4; // the files hold four decimals

    @Test
    void matchesThePythonReference() throws IOException {
        Detector detector = new Detector(DetectorSettings.DEFAULTS);
        Map<String, SymbolState> states = new HashMap<>();
        List<AnomalyAlert> alerts = new ArrayList<>();
        for (String[] w : rows("windows.csv", 5)) {
            alerts.addAll(detector.inspect(
                    Trades.window(w[0], Long.parseLong(w[1]), Long.parseLong(w[2]), Long.parseLong(w[3]),
                            Double.parseDouble(w[4])),
                    states.computeIfAbsent(w[0], s -> new SymbolState())));
        }

        List<String[]> expected = rows("alerts.csv", 8);
        assertTrue(expected.size() > 50);
        assertEquals(expected.size(), alerts.size());
        for (int i = 0; i < expected.size(); i++) {
            String[] want = expected.get(i);
            AnomalyAlert got = alerts.get(i);
            String where = String.join(" ", want);
            assertEquals(want[0], got.getSymbol(), where);
            assertEquals(Long.parseLong(want[1]), got.getTimestamp(), where);
            assertEquals(want[2], got.getAlertType().name(), where);
            assertEquals(want[3], got.getSeverity().name(), where);
            assertEquals(Double.parseDouble(want[4]), got.getZScore(), ROUNDING, where);
            assertEquals(Double.parseDouble(want[5]), got.getObservedValue(), ROUNDING, where);
            assertEquals(Double.parseDouble(want[6]), got.getBaselineValue(), ROUNDING, where);
            assertEquals(want[7].replace("\"", ""), got.getDescription(), where);
        }
    }

    /** Only the last column may contain commas. */
    private static List<String[]> rows(String file, int columns) throws IOException {
        List<String> lines = Files.readAllLines(Path.of("src/test/resources/golden", file));
        return lines.stream().skip(1).map(line -> line.split(",", columns)).toList();
    }
}
