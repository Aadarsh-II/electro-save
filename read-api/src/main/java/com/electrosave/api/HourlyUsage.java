package com.electrosave.api;

import java.time.Instant;

public record HourlyUsage(Instant hourStart, double energyWh, double avgPowerW, double maxPowerW, int samples) {
}
