package com.electrosave.api;

import com.electrosave.common.DeviceIds;
import com.electrosave.common.DeviceLatest;
import java.time.Clock;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestController
@RequestMapping("/api/devices")
public class DeviceController {

    private static final int MAX_RANGE_DAYS = 31;

    private final UsageService usage;
    private final Clock clock;

    public DeviceController(UsageService usage, Clock clock) {
        this.usage = usage;
        this.clock = clock;
    }

    /** Keyset pagination: pass the last device id of a page as {@code after} to get the next one. */
    @GetMapping
    public List<DeviceLatest> list(@RequestParam(defaultValue = "50") int limit,
                                   @RequestParam(defaultValue = "") String after) {
        if (limit < 1 || limit > 500) {
            throw new BadRequest("limit must be between 1 and 500");
        }
        return usage.list(limit, after);
    }

    @GetMapping("/{deviceId}/latest")
    public ResponseEntity<DeviceLatest> latest(@PathVariable String deviceId) {
        requireValid(deviceId);
        return usage.latest(deviceId)
                .map(c -> ResponseEntity.ok().header("X-Cache", c.header()).body(c.value()))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /** Hourly buckets for one UTC day (default: today). */
    @GetMapping("/{deviceId}/usage/hourly")
    public ResponseEntity<List<HourlyUsage>> hourly(
            @PathVariable String deviceId,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date) {
        requireValid(deviceId);
        Cached<List<HourlyUsage>> result = usage.hourly(deviceId, date != null ? date : LocalDate.now(clock));
        return ResponseEntity.ok().header("X-Cache", result.header()).body(result.value());
    }

    /** Daily totals for an inclusive UTC date range of up to 31 days (default: the last 7 days). */
    @GetMapping("/{deviceId}/usage/daily")
    public List<DailyUsage> daily(
            @PathVariable String deviceId,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate from,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate to) {
        requireValid(deviceId);
        LocalDate end = to != null ? to : LocalDate.now(clock);
        LocalDate start = from != null ? from : end.minusDays(6);
        if (start.isAfter(end) || ChronoUnit.DAYS.between(start, end) >= MAX_RANGE_DAYS) {
            throw new BadRequest("from..to must be ascending and at most " + MAX_RANGE_DAYS + " days");
        }
        return usage.daily(deviceId, start, end);
    }

    private static void requireValid(String deviceId) {
        if (!DeviceIds.isValid(deviceId)) {
            throw new BadRequest("invalid device id");
        }
    }

    static class BadRequest extends RuntimeException {
        BadRequest(String message) {
            super(message);
        }
    }

    @ExceptionHandler(BadRequest.class)
    ResponseEntity<Map<String, String>> badRequest(BadRequest e) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", e.getMessage()));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<Map<String, String>> typeMismatch(MethodArgumentTypeMismatchException e) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", "invalid value for " + e.getName()));
    }
}
