package com.pulsetrader.normalizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.pulsetrader.Trades;
import com.pulsetrader.avro.DeadLetter;
import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.avro.RejectReason;
import com.pulsetrader.avro.TradeEvent;
import java.nio.ByteBuffer;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class NormalizeFunctionTest {
    private static final byte[] PAYLOAD = {1, 2, 3};

    private static OneInputStreamOperatorTestHarness<SourceRecord, NormalizedTrade> process(SourceRecord record)
            throws Exception {
        var harness = new OneInputStreamOperatorTestHarness<>(new ProcessOperator<>(new NormalizeFunction()));
        harness.open();
        harness.setProcessingTime(Trades.T0);
        harness.processElement(record, 0);
        return harness;
    }

    private static SourceRecord record(TradeEvent trade) {
        SourceRecord record = new SourceRecord();
        record.trade = trade;
        record.payload = PAYLOAD;
        record.topic = "raw-trades";
        record.partition = 3;
        record.offset = 42;
        return record;
    }

    @Test
    void validTradeIsEnrichedWithNotionalValue() throws Exception {
        try (var harness = process(record(Trades.raw()))) {
            ProcessedTrade trade = harness.extractOutputValues().get(0).trade;
            assertEquals(1005.0, trade.getNotionalValue());
            assertEquals("AAPL", trade.getSymbol());
            assertEquals(Trades.T0, trade.getTimestamp());
        }
    }

    static Stream<Arguments> invalidTrades() {
        return Stream.of(
                invalid(RejectReason.MISSING_FIELD, t -> t.setEventId("")),
                invalid(RejectReason.MISSING_FIELD, t -> t.setSymbol(" ")),
                invalid(RejectReason.INVALID_PRICE, t -> t.setPrice(0)),
                invalid(RejectReason.INVALID_PRICE, t -> t.setPrice(-5)),
                invalid(RejectReason.INVALID_PRICE, t -> t.setPrice(Double.NaN)),
                invalid(RejectReason.INVALID_PRICE, t -> t.setPrice(Double.POSITIVE_INFINITY)),
                invalid(RejectReason.INVALID_QUANTITY, t -> t.setQuantity(0)),
                invalid(RejectReason.INVALID_QUANTITY, t -> t.setQuantity(Integer.MAX_VALUE)),
                invalid(RejectReason.INVALID_TIMESTAMP, t -> t.setTimestamp(0)),
                invalid(RejectReason.INVALID_TIMESTAMP, t -> t.setTimestamp(Trades.T0 + 60_000)));
    }

    private static Arguments invalid(RejectReason reason, Consumer<TradeEvent> change) {
        TradeEvent trade = Trades.raw();
        change.accept(trade);
        return Arguments.of(reason, trade);
    }

    @ParameterizedTest
    @MethodSource("invalidTrades")
    void invalidTradeIsKeptWholeInTheDeadLetterQueue(RejectReason reason, TradeEvent trade) throws Exception {
        try (var harness = process(record(trade))) {
            assertTrue(harness.extractOutputValues().isEmpty());
            DeadLetter letter = harness.getSideOutput(NormalizeFunction.REJECTED).peek().getValue();
            assertEquals(reason, letter.getReason());
            assertEquals("raw-trades", letter.getSourceTopic());
            assertEquals(3, letter.getSourcePartition());
            assertEquals(42, letter.getSourceOffset());
            assertEquals(ByteBuffer.wrap(PAYLOAD), letter.getPayload());
        }
    }

    @Test
    void undecodableMessageIsRejectedWithItsError() throws Exception {
        SourceRecord broken = record(null);
        broken.decodeError = "not Avro";
        try (var harness = process(broken)) {
            DeadLetter letter = harness.getSideOutput(NormalizeFunction.REJECTED).peek().getValue();
            assertEquals(RejectReason.UNDECODABLE, letter.getReason());
            assertEquals("not Avro", letter.getDetail());
        }
    }
}
