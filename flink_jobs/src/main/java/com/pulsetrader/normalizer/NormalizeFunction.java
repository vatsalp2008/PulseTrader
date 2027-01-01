package com.pulsetrader.normalizer;

import com.pulsetrader.avro.DeadLetter;
import com.pulsetrader.avro.ProcessedTrade;
import com.pulsetrader.avro.RejectReason;
import com.pulsetrader.avro.TradeEvent;
import java.nio.ByteBuffer;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/** Valid trades go to the main output, enriched; everything else to {@link #REJECTED}. */
class NormalizeFunction extends ProcessFunction<SourceRecord, NormalizedTrade> {
    static final OutputTag<DeadLetter> REJECTED = new OutputTag<>("rejected") {};

    @Override
    public void processElement(SourceRecord record, Context context, Collector<NormalizedTrade> out) {
        long now = context.timerService().currentProcessingTime();
        if (record.trade == null) {
            context.output(REJECTED, deadLetter(record, RejectReason.UNDECODABLE, record.decodeError, now));
            return;
        }
        TradeValidator.Rejection rejection = TradeValidator.check(record.trade, now);
        if (rejection != null) {
            context.output(REJECTED, deadLetter(record, rejection.reason(), rejection.detail(), now));
            return;
        }
        out.collect(new NormalizedTrade(enrich(record.trade), record.partition));
    }

    private static ProcessedTrade enrich(TradeEvent trade) {
        ProcessedTrade processed = new ProcessedTrade();
        processed.setEventId(trade.getEventId());
        processed.setSymbol(trade.getSymbol());
        processed.setTimestamp(trade.getTimestamp());
        processed.setPrice(trade.getPrice());
        processed.setQuantity(trade.getQuantity());
        processed.setSide(trade.getSide());
        processed.setNotionalValue(trade.getPrice() * trade.getQuantity());
        return processed;
    }

    private static DeadLetter deadLetter(SourceRecord record, RejectReason reason, String detail, long now) {
        return new DeadLetter(
                reason, detail, record.topic, record.partition, record.offset, now, ByteBuffer.wrap(record.payload));
    }
}
