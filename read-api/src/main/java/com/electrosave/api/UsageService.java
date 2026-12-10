package com.electrosave.api;

import com.electrosave.common.DeviceLatest;
import com.electrosave.common.RedisKeys;
import com.fasterxml.jackson.core.type.TypeReference;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Service;

@Service
public class UsageService {

    private static final TypeReference<DeviceLatest> LATEST = new TypeReference<>() {
    };
    private static final TypeReference<List<HourlyUsage>> HOURLY = new TypeReference<>() {
    };

    private final DeviceRepository repo;
    private final RedisJsonCache cache;
    private final CacheTtlPolicy ttl;

    public UsageService(DeviceRepository repo, RedisJsonCache cache, CacheTtlPolicy ttl) {
        this.repo = repo;
        this.cache = cache;
        this.ttl = ttl;
    }

    /** Usually a hit: the ingest worker writes this key through after every batch. */
    public Optional<Cached<DeviceLatest>> latest(String deviceId) {
        return cache.get(RedisKeys.latest(deviceId), LATEST, ttl.forLatest(), () -> repo.latest(deviceId));
    }

    /** Cached per device per UTC day; the ingest worker deletes the key when that day's data changes. */
    public Cached<List<HourlyUsage>> hourly(String deviceId, LocalDate day) {
        return cache.get(RedisKeys.usageDay(deviceId, day), HOURLY, ttl.forUsageDay(day),
                        () -> Optional.of(repo.hourly(deviceId, day)))
                .orElseThrow();
    }

    /** Built from the per-day hourly entries, so it shares their cache instead of adding new keys. */
    public List<DailyUsage> daily(String deviceId, LocalDate from, LocalDate to) {
        List<DailyUsage> days = new ArrayList<>();
        for (LocalDate d = from; !d.isAfter(to); d = d.plusDays(1)) {
            List<HourlyUsage> hours = hourly(deviceId, d).value();
            double energy = hours.stream().mapToDouble(HourlyUsage::energyWh).sum();
            double peak = hours.stream().mapToDouble(HourlyUsage::maxPowerW).max().orElse(0);
            int samples = hours.stream().mapToInt(HourlyUsage::samples).sum();
            days.add(new DailyUsage(d, energy, peak, samples));
        }
        return days;
    }

    public List<DeviceLatest> list(int limit, String after) {
        return repo.list(limit, after);
    }
}
