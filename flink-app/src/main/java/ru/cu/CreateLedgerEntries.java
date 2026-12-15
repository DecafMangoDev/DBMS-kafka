package ru.cu;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

public class CreateLedgerEntries implements FlatMapFunction<Transfer, LedgerEntry> {
    @Override
    public void flatMap(Transfer transfer, Collector<LedgerEntry> out) {
        String[] fields = transfer.value.split(" ");
        long amount = Long.parseLong(fields[2]);
        out.collect(new LedgerEntry(fields[0], transfer.id, -amount));
        out.collect(new LedgerEntry(fields[1], transfer.id, amount));
    }
}
