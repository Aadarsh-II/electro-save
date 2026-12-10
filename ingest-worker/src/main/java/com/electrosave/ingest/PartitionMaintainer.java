package com.electrosave.ingest;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Keeps daily partitions of {@code readings} ahead of time and drops expired ones.
 * Dropping a partition is a metadata operation, unlike a {@code DELETE} of millions of rows.
 *
 * <p>Several workers may run this; a MySQL named lock makes sure only one alters the table at a time.
 */
@Component
public class PartitionMaintainer {

    private static final Logger log = LoggerFactory.getLogger(PartitionMaintainer.class);
    private static final String LOCK = "electrosave.partition-maintenance";

    private final JdbcTemplate jdbc;
    private final Clock clock;
    private final PartitionProperties props;

    public PartitionMaintainer(JdbcTemplate jdbc, Clock clock, PartitionProperties props) {
        this.jdbc = jdbc;
        this.clock = clock;
        this.props = props;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onStartup() {
        maintain();
    }

    @Scheduled(cron = "${electrosave.partitions.cron:0 7 * * * *}", zone = "UTC")
    public void maintain() {
        try {
            jdbc.execute((ConnectionCallback<Void>) this::maintainWithLock);
        } catch (RuntimeException e) {
            log.error("Partition maintenance failed; will retry on the next run", e);
        }
    }

    private Void maintainWithLock(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            try (ResultSet rs = st.executeQuery("SELECT GET_LOCK('" + LOCK + "', 0)")) {
                if (!rs.next() || rs.getInt(1) != 1) {
                    log.debug("Another worker is maintaining partitions");
                    return null;
                }
            }
            try {
                List<String> existing = new ArrayList<>();
                try (ResultSet rs = st.executeQuery("""
                        SELECT PARTITION_NAME FROM information_schema.PARTITIONS
                        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'readings' AND PARTITION_NAME IS NOT NULL
                        """)) {
                    while (rs.next()) {
                        existing.add(rs.getString(1));
                    }
                }
                LocalDate today = LocalDate.now(clock);
                PartitionPlanner.Plan plan = PartitionPlanner.plan(existing, today, props.daysAhead(), props.retentionDays());
                if (!plan.create().isEmpty()) {
                    String parts = plan.create().stream()
                            .map(d -> "PARTITION " + PartitionPlanner.name(d) + " VALUES LESS THAN ('" + d.plusDays(1) + " 00:00:00')")
                            .collect(Collectors.joining(", "));
                    st.execute("ALTER TABLE readings REORGANIZE PARTITION " + PartitionPlanner.FUTURE + " INTO ("
                            + parts + ", PARTITION " + PartitionPlanner.FUTURE + " VALUES LESS THAN (MAXVALUE))");
                    log.info("Created readings partitions for {}", plan.create());
                }
                if (!plan.drop().isEmpty()) {
                    st.execute("ALTER TABLE readings DROP PARTITION " + String.join(", ", plan.drop()));
                    log.info("Dropped expired readings partitions {}", plan.drop());
                }
            } finally {
                st.executeQuery("SELECT RELEASE_LOCK('" + LOCK + "')").close();
            }
        }
        return null;
    }
}
