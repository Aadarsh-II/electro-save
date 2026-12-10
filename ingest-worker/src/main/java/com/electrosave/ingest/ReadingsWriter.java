package com.electrosave.ingest;

import com.electrosave.common.Reading;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Applies a {@link BatchPlan} to MySQL in a single transaction: one commit per batch instead of
 * one per reading.
 *
 * <ol>
 *   <li>{@code INSERT IGNORE} the readings. The (device_id, reading_ts) primary key makes
 *       redelivered or repeated readings no-ops; the affected-row count tells us how many were new.</li>
 *   <li>Upsert {@code device_state}, only moving forward in time, so a late reading never
 *       overwrites a newer state.</li>
 *   <li>Recompute each touched hourly rollup from the raw readings. Recomputing (instead of
 *       {@code total = total + delta}) is idempotent by construction: duplicates, retries and late
 *       data can't double-count.</li>
 * </ol>
 *
 * <p>READ COMMITTED makes the {@code INSERT ... SELECT} read the readings table without gap locks,
 * so consumers working on neighbouring devices don't block or deadlock each other.
 */
@Repository
public class ReadingsWriter {

    private final JdbcTemplate jdbc;
    private final IngestProperties props;

    public ReadingsWriter(JdbcTemplate jdbc, IngestProperties props) {
        this.jdbc = jdbc;
        this.props = props;
    }

    public record WriteResult(int inserted) {
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public WriteResult write(BatchPlan plan) {
        int inserted = insertReadings(plan.readings());
        upsertDeviceState(plan.devices());
        recomputeRollups(new ArrayList<>(plan.buckets()));
        return new WriteResult(inserted);
    }

    private int insertReadings(List<Reading> readings) {
        int inserted = 0;
        for (List<Reading> chunk : chunks(readings, props.insertChunkSize())) {
            StringBuilder sql = new StringBuilder(
                    "INSERT IGNORE INTO readings (device_id, reading_ts, power_w, energy_wh) VALUES ");
            List<Object> args = new ArrayList<>(chunk.size() * 4);
            for (int i = 0; i < chunk.size(); i++) {
                Reading r = chunk.get(i);
                sql.append(i == 0 ? "(?,?,?,?)" : ",(?,?,?,?)");
                args.add(r.deviceId());
                args.add(utc(r.ts()));
                args.add(r.powerW());
                args.add(r.energyWh());
            }
            inserted += jdbc.update(sql.toString(), args.toArray());
        }
        return inserted;
    }

    private void upsertDeviceState(Collection<BatchPlan.DeviceSummary> devices) {
        if (devices.isEmpty()) {
            return;
        }
        StringBuilder sql = new StringBuilder(
                "INSERT INTO device_state (device_id, last_seen, power_w, energy_wh, first_seen, updated_at) VALUES ");
        List<Object> args = new ArrayList<>(devices.size() * 5);
        boolean first = true;
        for (BatchPlan.DeviceSummary d : devices) {
            sql.append(first ? "(?,?,?,?,?,UTC_TIMESTAMP(3))" : ",(?,?,?,?,?,UTC_TIMESTAMP(3))");
            first = false;
            args.add(d.deviceId());
            args.add(utc(d.latest().ts()));
            args.add(d.latest().powerW());
            args.add(d.latest().energyWh());
            args.add(utc(d.earliestTs()));
        }
        // MySQL applies these assignments left to right, so last_seen must be updated last:
        // the IF() conditions above it need to compare against the old value.
        sql.append(" AS incoming ON DUPLICATE KEY UPDATE ")
                .append("power_w = IF(incoming.last_seen > device_state.last_seen, incoming.power_w, device_state.power_w), ")
                .append("energy_wh = IF(incoming.last_seen > device_state.last_seen, incoming.energy_wh, device_state.energy_wh), ")
                .append("first_seen = LEAST(device_state.first_seen, incoming.first_seen), ")
                .append("updated_at = incoming.updated_at, ")
                .append("last_seen = GREATEST(device_state.last_seen, incoming.last_seen)");
        jdbc.update(sql.toString(), args.toArray());
    }

    private void recomputeRollups(List<HourBucket> buckets) {
        for (List<HourBucket> chunk : chunks(buckets, props.rollupChunkSize())) {
            StringBuilder where = new StringBuilder();
            List<Object> args = new ArrayList<>(chunk.size() * 3);
            for (int i = 0; i < chunk.size(); i++) {
                HourBucket b = chunk.get(i);
                where.append(i == 0 ? "" : " OR ")
                        .append("(r.device_id = ? AND r.reading_ts >= ? AND r.reading_ts < ?)");
                args.add(b.deviceId());
                args.add(utc(b.hourStart()));
                args.add(utc(b.hourEnd()));
            }
            String sql = """
                    INSERT INTO usage_hourly
                        (device_id, hour_start, energy_wh, avg_power_w, max_power_w, samples, updated_at)
                    SELECT * FROM (
                        SELECT r.device_id AS agg_device,
                               CAST(DATE_FORMAT(r.reading_ts, '%Y-%m-%d %H:00:00') AS DATETIME) AS agg_hour,
                               SUM(r.energy_wh) AS agg_energy,
                               AVG(r.power_w)   AS agg_avg,
                               MAX(r.power_w)   AS agg_max,
                               COUNT(*)         AS agg_samples,
                               UTC_TIMESTAMP(3) AS agg_updated
                        FROM readings r
                        WHERE %s
                        GROUP BY agg_device, agg_hour
                    ) AS agg
                    ON DUPLICATE KEY UPDATE
                        energy_wh = agg_energy, avg_power_w = agg_avg, max_power_w = agg_max,
                        samples = agg_samples, updated_at = agg_updated
                    """.replace("%s", where);
            jdbc.update(sql, args.toArray());
        }
    }

    /** DATETIME columns hold UTC wall-clock time; binding LocalDateTime avoids any session time-zone shifts. */
    static LocalDateTime utc(Instant instant) {
        return LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    static <T> List<List<T>> chunks(List<T> items, int size) {
        List<List<T>> out = new ArrayList<>();
        for (int i = 0; i < items.size(); i += size) {
            out.add(items.subList(i, Math.min(items.size(), i + size)));
        }
        return out;
    }
}
