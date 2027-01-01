package com.pulsetrader.detector;

import com.pulsetrader.avro.AnomalyAlert;
import com.pulsetrader.common.SymbolWindow;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Runs the {@link Detector} with each symbol's memory in Flink state. Keeping baselines
 * here instead of in Redis means they are checkpointed together with the Kafka
 * offsets, so after a failure they match the trades being replayed.
 */
class DetectFunction extends KeyedProcessFunction<String, SymbolWindow, AnomalyAlert> {
    private final Detector detector;
    private transient ValueState<SymbolState> states;

    DetectFunction(DetectorSettings settings) {
        this.detector = new Detector(settings);
    }

    @Override
    public void open(OpenContext context) {
        states = getRuntimeContext().getState(new ValueStateDescriptor<>("symbol", SymbolState.class));
    }

    @Override
    public void processElement(SymbolWindow window, Context context, Collector<AnomalyAlert> out) throws Exception {
        SymbolState state = states.value();
        if (state == null) {
            state = new SymbolState();
        }
        detector.inspect(window, state).forEach(out::collect);
        states.update(state);
    }
}
