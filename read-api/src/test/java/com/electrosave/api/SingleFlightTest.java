package com.electrosave.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SingleFlightTest {

    @Test
    void concurrentMissesForTheSameKeyHitTheLoaderOnce() throws Exception {
        SingleFlight singleFlight = new SingleFlight();
        AtomicInteger loads = new AtomicInteger();
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(pool.submit(() -> singleFlight.load("k", () -> {
                    loads.incrementAndGet();
                    await(release);
                    return "value";
                })));
            }
            Thread.sleep(200); // let every caller arrive while the first load is blocked
            release.countDown();
            for (Future<String> f : results) {
                assertThat(f.get(5, TimeUnit.SECONDS)).isEqualTo("value");
            }
            assertThat(loads.get()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void failureIsNotCachedAndNextCallRetries() {
        SingleFlight singleFlight = new SingleFlight();
        try {
            singleFlight.load("k", () -> {
                throw new IllegalStateException("db down");
            });
        } catch (IllegalStateException expected) {
            // expected
        }
        assertThat(singleFlight.load("k", () -> "ok")).isEqualTo("ok");
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
