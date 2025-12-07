package ma.enset.eventdriven.events;

import lombok.Builder;

import java.util.Date;

@Builder
public record PageEvent(
        String name,
        String user,
        Date date,
        long duration
) {}
