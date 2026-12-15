package ru.cu;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

public class TransferDeduplicator extends KeyedProcessFunction<String, Transfer, Transfer> {
    public static final OutputTag<Transfer> DUPLICATES = new OutputTag<Transfer>("duplicates") {};
    private static final long RETENTION_MS = Duration.ofMinutes(1).toMillis();

    private transient ValueState<Long> expiresAt;

    @Override
    public void open(OpenContext context) {
        expiresAt = getRuntimeContext().getState(new ValueStateDescriptor<>("expires-at", Long.class));
    }

    @Override
    public void processElement(Transfer transfer, Context ctx, Collector<Transfer> out) throws Exception {
        long timestamp = ctx.timestamp();
        Long deadline = expiresAt.value();
        if (deadline != null && timestamp < deadline) {
            ctx.output(DUPLICATES, transfer);
            return;
        }

        // Метка времени записи может опережать watermark и вызов старого таймера.
        if (deadline != null) {
            ctx.timerService().deleteEventTimeTimer(deadline);
        }
        long newDeadline = timestamp + RETENTION_MS;
        expiresAt.update(newDeadline);
        ctx.timerService().registerEventTimeTimer(newDeadline);
        out.collect(transfer);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Transfer> out) {
        expiresAt.clear();
    }
}
