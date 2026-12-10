package com.electrosave.api;

import com.electrosave.common.DeviceLatest;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

/** Read-only queries; the API connects with a SELECT-only MySQL user. */
@Repository
public class DeviceRepository {

    private final JdbcTemplate jdbc;

    public DeviceRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<DeviceLatest> list(int limit, String after) {
        return jdbc.query("""
                SELECT device_id, last_seen, power_w, energy_wh FROM device_state
                WHERE device_id > ? ORDER BY device_id LIMIT ?
                """, DeviceRepository::latest, after, limit);
    }

    public Optional<DeviceLatest> latest(String deviceId) {
        return jdbc.query("SELECT device_id, last_seen, power_w, energy_wh FROM device_state WHERE device_id = ?",
                DeviceRepository::latest, deviceId).stream().findFirst();
    }

    public List<HourlyUsage> hourly(String deviceId, LocalDate day) {
        return jdbc.query("""
                SELECT hour_start, energy_wh, avg_power_w, max_power_w, samples FROM usage_hourly
                WHERE device_id = ? AND hour_start >= ? AND hour_start < ?
                ORDER BY hour_start
                """,
                (rs, i) -> new HourlyUsage(
                        utc(rs, "hour_start").toInstant(ZoneOffset.UTC),
                        rs.getDouble("energy_wh"), rs.getDouble("avg_power_w"),
                        rs.getDouble("max_power_w"), rs.getInt("samples")),
                deviceId, day.atStartOfDay(), day.plusDays(1).atStartOfDay());
    }

    private static DeviceLatest latest(ResultSet rs, int i) throws SQLException {
        return new DeviceLatest(rs.getString("device_id"), utc(rs, "last_seen").toInstant(ZoneOffset.UTC),
                rs.getDouble("power_w"), rs.getDouble("energy_wh"));
    }

    private static LocalDateTime utc(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, LocalDateTime.class);
    }
}
