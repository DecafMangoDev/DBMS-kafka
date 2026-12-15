package ru.cu;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BalanceCalculatorTest {
    private static KeyedOneInputStreamOperatorTestHarness<String, LedgerEntry, Tuple2<String, Long>>
    harness() throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new BalanceCalculator()), entry -> entry.account, Types.STRING);
    }

    @Test
    void emitsEachBalanceAndRestoresAccountsIndependently() throws Exception {
        OperatorSubtaskState snapshot;
        try (var test = harness()) {
            test.open();
            test.processElement(new StreamRecord<>(new LedgerEntry("cash", "tx-00001", -100)));
            test.processElement(new StreamRecord<>(new LedgerEntry("a001", "tx-00001", 100)));
            test.processElement(new StreamRecord<>(new LedgerEntry("a001", "tx-00201", -120)));
            assertEquals(List.of(Tuple2.of("cash", -100L), Tuple2.of("a001", 100L),
                    Tuple2.of("a001", -20L)), test.extractOutputValues());
            snapshot = test.snapshot(1, 1000);
        }
        try (var restored = harness()) {
            restored.initializeState(snapshot);
            restored.open();
            restored.processElement(new StreamRecord<>(new LedgerEntry("cash", "tx-00202", -20)));
            restored.processElement(new StreamRecord<>(new LedgerEntry("a001", "tx-00202", 20)));
            assertEquals(List.of(Tuple2.of("cash", -120L), Tuple2.of("a001", 0L)),
                    restored.extractOutputValues());
        }
    }
}
