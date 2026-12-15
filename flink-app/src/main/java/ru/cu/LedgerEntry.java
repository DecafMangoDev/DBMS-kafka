package ru.cu;

public class LedgerEntry {
    public String account;
    public String transferId;
    public long amount;

    public LedgerEntry() {
    }

    public LedgerEntry(String account, String transferId, long amount) {
        this.account = account;
        this.transferId = transferId;
        this.amount = amount;
    }

    public String ledgerValue() {
        return transferId + (amount > 0 ? " +" : " ") + amount;
    }
}
