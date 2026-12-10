package com.electrosave.api;

import java.time.LocalDate;

public record DailyUsage(LocalDate date, double energyWh, double peakPowerW, int samples) {
}
