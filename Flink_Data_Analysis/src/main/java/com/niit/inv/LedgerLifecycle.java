package com.niit.inv;

public final class LedgerLifecycle {
    private LedgerLifecycle() {}

    public static void apply(Event old, Event e) {
        if (old == null) {
            e.check("OPEN".equals(e.action), "EXPECTED_OPEN");
            e.check(e.qtyDelta >= 0, "NEGATIVE_BALANCE");
            e.balance = e.qtyDelta;
            return;
        }
        e.check(!"OPEN".equals(e.action), "DUPLICATE_OPEN");
        e.check(e.ms > old.ms, "LEDGER_TIME_ORDER");
        long next = old.balance + e.qtyDelta;
        e.check(next >= 0, "NEGATIVE_BALANCE");
        e.balance = next;
    }
}
