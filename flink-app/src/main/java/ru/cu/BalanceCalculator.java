package ru.cu;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class BalanceCalculator extends KeyedProcessFunction<String, LedgerEntry, Tuple2<String, Long>> {
    private transient ValueState<Long> balance;

    @Override
    public void open(OpenContext context) {
        balance = getRuntimeContext().getState(new ValueStateDescriptor<>("balance", Long.class));
    }

    @Override
    public void processElement(LedgerEntry entry, Context ctx, Collector<Tuple2<String, Long>> out)
            throws Exception {
        Long current = balance.value();
        long updated = (current == null ? 0L : current) + entry.amount;
        balance.update(updated);
        out.collect(Tuple2.of(ctx.getCurrentKey(), updated));
    }
}
