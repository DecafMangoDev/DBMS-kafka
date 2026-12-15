package ru.cu;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TransferDeduplicatorTest {
    private static KeyedOneInputStreamOperatorTestHarness<String, Transfer, Transfer> harness()
            throws Exception {
        return new KeyedOneInputStreamOperatorTestHarness<>(
                new KeyedProcessOperator<>(new TransferDeduplicator()), t -> t.id, Types.STRING);
    }

    private static StreamRecord<Transfer> record(String id, long timestamp) {
        return new StreamRecord<>(new Transfer(id, "a084 a117 21"), timestamp);
    }

    @Test
    void routesEveryRepeatToSideOutputAndKeepsDifferentIds() throws Exception {
        try (var test = harness()) {
            test.open();
            test.processElement(record("tx-00201", 0));
            test.processElement(record("tx-00202", 100));
            test.processElement(record("tx-00201", 200));
            test.processElement(record("tx-00201", 30_000));

            assertEquals(2, test.extractOutputValues().size());
            var duplicates = test.getSideOutput(TransferDeduplicator.DUPLICATES);
            assertEquals(2, duplicates.size());
            for (var duplicate : duplicates) {
                assertEquals("tx-00201", duplicate.getValue().id);
                assertEquals("a084 a117 21", duplicate.getValue().value);
            }
        }
    }

    @Test
    void restoresStateAndExpiresItByEventTime() throws Exception {
        OperatorSubtaskState snapshot;
        try (var test = harness()) {
            test.open();
            test.processElement(record("tx-00201", 0));
            snapshot = test.snapshot(1, 1_000);
        }
        try (var restored = harness()) {
            restored.initializeState(snapshot);
            restored.open();
            restored.setProcessingTime(300_000);
            restored.processElement(record("tx-00201", 30_000));
            assertEquals(1, restored.getSideOutput(TransferDeduplicator.DUPLICATES).size());
            restored.processWatermark(new Watermark(60_000));
            assertEquals(0, restored.numKeyedStateEntries());
            restored.processElement(record("tx-00201", 300_000));
            assertEquals(1, restored.extractOutputValues().size());
        }
    }

    @Test
    void oldTimerCannotClearANewWindowWhenWatermarkLags() throws Exception {
        try (var test = harness()) {
            test.open();
            test.processElement(record("tx-00201", 0));
            test.processElement(record("tx-00201", 60_000));
            test.processWatermark(new Watermark(60_000));
            test.processElement(record("tx-00201", 61_000));
            assertEquals(2, test.extractOutputValues().size());
            assertEquals(1, test.getSideOutput(TransferDeduplicator.DUPLICATES).size());
        }
    }
}
