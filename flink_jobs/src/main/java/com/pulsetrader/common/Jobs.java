package com.pulsetrader.common;

import java.time.Duration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Execution settings shared by every job. */
public final class Jobs {
    private Jobs() {}

    public static StreamExecutionEnvironment environment(Duration checkpointInterval) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Chained operators hand records over without copying. Safe because no
        // operator here modifies or keeps a record it has passed on.
        env.getConfig().enableObjectReuse();
        // Fail at submit time, not in production, if a type would need the slow
        // fallback serializer (whose state can't be evolved).
        env.getConfig().disableGenericTypes();

        env.enableCheckpointing(checkpointInterval.toMillis(), CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setCheckpointTimeout(Duration.ofMinutes(1).toMillis());
        checkpoints.setMinPauseBetweenCheckpoints(checkpointInterval.toMillis() / 5);
        checkpoints.setTolerableCheckpointFailureNumber(3);
        // Keep the last checkpoint when the cluster goes away, so deploy.sh can resume
        // from it. Resuming from anything older would publish trades twice. Set here
        // because Flink ignores the cluster's own setting for submitted jobs.
        checkpoints.setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        return env;
    }
}
