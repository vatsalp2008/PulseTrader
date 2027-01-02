package com.pulsetrader.common;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.connector.jdbc.core.datastream.sink.JdbcSink;

/**
 * TimescaleDB sinks. Delivery is at-least-once, so after a failure some rows are
 * written again; every statement is an upsert on a unique key, which makes the
 * repeat harmless.
 */
public final class Database {
    private Database() {}

    public static <T> Sink<T> upsertSink(String sql, JdbcStatementBuilder<T> bind) {
        // Not reWriteBatchedInserts: it merges a batch into one statement, which fails
        // if a window and its correction are both in it.
        String url = "jdbc:postgresql://%s:%s/%s?currentSchema=%s".formatted(
                Env.get("TIMESCALE_HOST", "localhost"),
                Env.get("TIMESCALE_PORT", "15432"),
                Env.get("TIMESCALE_DB", "pulsetrader"),
                // Another schema lets a test run write beside the real tables.
                Env.get("TIMESCALE_SCHEMA", "public"));
        return JdbcSink.<T>builder()
                .withQueryStatement(sql, bind)
                .withExecutionOptions(JdbcExecutionOptions.builder()
                        .withBatchSize(500)
                        .withBatchIntervalMs(200)
                        .withMaxRetries(5)
                        .build())
                .buildAtLeastOnce(new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(url)
                        .withDriverName("org.postgresql.Driver")
                        .withUsername(Env.get("TIMESCALE_USER", "pulsetrader"))
                        .withPassword(Env.get("TIMESCALE_PASSWORD", "pulsetrader"))
                        .build());
    }

    public static OffsetDateTime time(long epochMs) {
        return Instant.ofEpochMilli(epochMs).atOffset(ZoneOffset.UTC);
    }
}
