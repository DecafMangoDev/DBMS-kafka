package ru.cu;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CreateLedgerEntriesTest {
    @Test
    void emitsDebitAndCreditForTheSameTransfer() {
        var entries = new ArrayList<LedgerEntry>();
        var transfer = new Transfer("tx-00201", "a084 a117 21");
        new CreateLedgerEntries().flatMap(transfer, new ListCollector<>(entries));

        assertEquals(2, entries.size());
        assertEquals("a084", entries.get(0).account);
        assertEquals("tx-00201 -21", entries.get(0).ledgerValue());
        assertEquals("a117", entries.get(1).account);
        assertEquals("tx-00201 +21", entries.get(1).ledgerValue());
        assertEquals(0, entries.get(0).amount + entries.get(1).amount);
    }
}
