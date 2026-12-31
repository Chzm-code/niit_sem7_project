package com.niit.cln;

public final class TicketLifecycle {
    private TicketLifecycle() {}

    public static void apply(Event old, Event e) {
        if (old == null) {
            e.check("CREATE".equals(e.action), "EXPECTED_CREATE");
            e.delta = 1;
            return;
        }
        e.check(
                old.site.equals(e.site)
                        && old.get("zone").equals(e.get("zone"))
                        && old.get("task_type").equals(e.get("task_type"))
                        && old.get("source").equals(e.get("source"))
                        && old.get("priority").equals(e.get("priority"))
                        && old.get("due_at").equals(e.get("due_at")),
                "TICKET_ATTRIBUTES");
        e.check(e.ms >= old.ms, "TICKET_TIME_ORDER");
        boolean claimFromCreate = "CREATE".equals(old.action) && "CLAIM".equals(e.action);
        boolean claimFromFail =
                "INSPECT".equals(old.action)
                        && "FAIL".equals(old.get("inspection"))
                        && "CLAIM".equals(e.action);
        boolean finish = "CLAIM".equals(old.action) && "FINISH".equals(e.action);
        boolean inspect = "FINISH".equals(old.action) && "INSPECT".equals(e.action);
        e.check(claimFromCreate || claimFromFail || finish || inspect, "TICKET_TRANSITION");
        if (claimFromCreate || claimFromFail) {
            e.delta = -1;
        } else if (inspect && "FAIL".equals(e.get("inspection"))) {
            e.delta = 1;
        } else {
            e.delta = 0;
        }
    }
}
