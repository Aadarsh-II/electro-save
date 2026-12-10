package com.electrosave.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDate;
import java.util.List;
import org.junit.jupiter.api.Test;

class PartitionPlannerTest {

    private static final LocalDate TODAY = LocalDate.of(2026, 12, 10);

    @Test
    void freshTableGetsTodayPlusDaysAhead() {
        var plan = PartitionPlanner.plan(List.of("p_future"), TODAY, 3, 30);
        assertThat(plan.create()).containsExactly(
                LocalDate.of(2026, 12, 10), LocalDate.of(2026, 12, 11),
                LocalDate.of(2026, 12, 12), LocalDate.of(2026, 12, 13));
        assertThat(plan.drop()).isEmpty();
    }

    @Test
    void onlyAddsDaysAfterTheNewestExistingPartition() {
        var plan = PartitionPlanner.plan(List.of("p20261210", "p20261211", "p20261212", "p_future"), TODAY, 3, 30);
        assertThat(plan.create()).containsExactly(LocalDate.of(2026, 12, 13));
    }

    @Test
    void nothingToDoWhenUpToDate() {
        var plan = PartitionPlanner.plan(List.of("p20261210", "p20261211", "p20261212", "p20261213", "p_future"), TODAY, 3, 30);
        assertThat(plan.isEmpty()).isTrue();
    }

    @Test
    void afterDowntimeStartsFromTodayAndDropsExpiredDays() {
        var plan = PartitionPlanner.plan(List.of("p20261101", "p20261102", "p_future"), TODAY, 1, 30);
        assertThat(plan.create()).containsExactly(LocalDate.of(2026, 12, 10), LocalDate.of(2026, 12, 11));
        assertThat(plan.drop()).containsExactly("p20261101", "p20261102");
    }

    @Test
    void namesRoundTrip() {
        assertThat(PartitionPlanner.name(TODAY)).isEqualTo("p20261210");
        assertThat(PartitionPlanner.parse("p20261210")).contains(TODAY);
        assertThat(PartitionPlanner.parse("p_future")).isEmpty();
    }
}
