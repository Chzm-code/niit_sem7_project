package com.niit.ord;

public final class OrderLifecycle {
    private OrderLifecycle() {}

    public static void apply(Event old, Event e) {
        boolean queued = "QUEUED".equals(e.action);
        if (old == null) {
            e.check(queued, "EXPECTED_QUEUE");
        } else {
            e.check(
                    old.site.equals(e.site)
                            && old.get("program").equals(e.get("program"))
                            && old.get("queued_at").equals(e.get("queued_at")),
                    "ORDER_ATTRIBUTES");
            boolean leave =
                    "QUEUED".equals(old.action)
                            && ("STARTED".equals(e.action) || "CANCELLED".equals(e.action));
            boolean finish =
                    "STARTED".equals(old.action)
                            && "COMPLETED".equals(e.action)
                            && old.get("machine_id").equals(e.get("machine_id"));
            e.check(leave || finish, "ORDER_TRANSITION");
        }
        e.delta = queued ? 1 : ("COMPLETED".equals(e.action) ? 0 : -1);
    }
}
