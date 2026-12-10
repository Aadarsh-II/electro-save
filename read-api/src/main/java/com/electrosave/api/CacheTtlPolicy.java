package com.electrosave.api;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDate;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

@Component
public class CacheTtlPolicy {

    private final CacheProperties props;
    private final Clock clock;

    public CacheTtlPolicy(CacheProperties props, Clock clock) {
        this.props = props;
        this.clock = clock;
    }

    public Duration forUsageDay(LocalDate day) {
        boolean stillChanging = !day.isBefore(LocalDate.now(clock));
        return withJitter(stillChanging ? props.todayTtl() : props.pastTtl());
    }

    public Duration forLatest() {
        return withJitter(props.latestTtl());
    }

    Duration withJitter(Duration base) {
        double factor = 1 + ThreadLocalRandom.current().nextDouble(-props.jitter(), props.jitter());
        return Duration.ofMillis(Math.max(1000, Math.round(base.toMillis() * factor)));
    }
}
