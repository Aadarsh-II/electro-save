package com.electrosave.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

class CacheTtlPolicyTest {

    private final CacheTtlPolicy policy = new CacheTtlPolicy(
            new CacheProperties(Duration.ofMinutes(5), Duration.ofHours(6), Duration.ofHours(1), 0.1),
            Clock.fixed(Instant.parse("2026-12-10T12:00:00Z"), ZoneOffset.UTC));

    @RepeatedTest(20)
    void todayIsShortLivedWithinJitterBounds() {
        Duration ttl = policy.forUsageDay(LocalDate.of(2026, 12, 10));
        assertThat(ttl).isBetween(Duration.ofSeconds(270), Duration.ofSeconds(330));
    }

    @Test
    void pastDaysLiveLonger() {
        Duration ttl = policy.forUsageDay(LocalDate.of(2026, 12, 9));
        assertThat(ttl).isBetween(Duration.ofMinutes(324), Duration.ofMinutes(396));
    }
}
