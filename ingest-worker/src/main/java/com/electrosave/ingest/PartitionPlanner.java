package com.electrosave.ingest;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Decides which daily partitions of {@code readings} to add and drop. Pure logic; the SQL lives in
 * {@link PartitionMaintainer}.
 *
 * <p>Layout: {@code pYYYYMMDD VALUES LESS THAN ('next day')} per day, plus a catch-all
 * {@code p_future VALUES LESS THAN (MAXVALUE)}. New days are split out of {@code p_future}.
 */
public final class PartitionPlanner {

    static final String FUTURE = "p_future";
    private static final DateTimeFormatter NAME = DateTimeFormatter.ofPattern("'p'yyyyMMdd");

    public record Plan(List<LocalDate> create, List<String> drop) {
        public boolean isEmpty() {
            return create.isEmpty() && drop.isEmpty();
        }
    }

    private PartitionPlanner() {
    }

    public static Plan plan(Collection<String> existingNames, LocalDate today, int daysAhead, int retentionDays) {
        TreeSet<LocalDate> existing = new TreeSet<>();
        for (String name : existingNames) {
            parse(name).ifPresent(existing::add);
        }

        // Only ever split p_future, so new days must come after the newest existing day.
        // If the service was down for a while, today's partition simply also covers the gap.
        LocalDate from = existing.isEmpty() ? today : max(existing.last().plusDays(1), today);
        List<LocalDate> create = new ArrayList<>();
        for (LocalDate d = from; !d.isAfter(today.plusDays(daysAhead)); d = d.plusDays(1)) {
            create.add(d);
        }

        LocalDate cutoff = today.minusDays(retentionDays);
        List<String> drop = existing.stream().filter(d -> d.isBefore(cutoff)).map(PartitionPlanner::name).toList();
        return new Plan(create, drop);
    }

    public static String name(LocalDate day) {
        return NAME.format(day);
    }

    static Optional<LocalDate> parse(String name) {
        if (name == null || !name.matches("p\\d{8}")) {
            return Optional.empty();
        }
        return Optional.of(LocalDate.parse(name.substring(1), DateTimeFormatter.BASIC_ISO_DATE));
    }

    private static LocalDate max(LocalDate a, LocalDate b) {
        return a.isAfter(b) ? a : b;
    }
}
