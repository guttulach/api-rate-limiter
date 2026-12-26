package com.api.rate.limiter.bucket;

import com.api.rate.limiter.EndpointType;
import com.api.rate.limiter.Result;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class TokenBucketRateLimiterTest {

    private final AtomicLong clock = new AtomicLong(0);

    private TokenBucketRateLimiter limiter(int capacity) {
        return new TokenBucketRateLimiter("client-1", EndpointType.READ, capacity, clock::get);
    }

    private void advanceMs(double ms) {
        clock.addAndGet((long) (ms * 1_000_000));
    }

    @Test
    void allowsBurstUpToCapacityThenDenies() {
        TokenBucketRateLimiter limiter = limiter(5);

        for (int i = 0; i < 5; i++) {
            assertTrue(limiter.acquire().allowed(), "request " + i + " should be allowed");
        }
        Result denied = limiter.acquire();
        assertFalse(denied.allowed());
        assertTrue(denied.retryAfter() > 0);
    }

    @Test
    void refillsOneTokenAfterItsIntervalElapses() {
        // 60 per minute = 1 token per 1000 ms
        TokenBucketRateLimiter limiter = limiter(60);
        drain(limiter, 60);

        advanceMs(999);
        assertFalse(limiter.acquire().allowed());

        advanceMs(1);
        assertTrue(limiter.acquire().allowed());
        assertFalse(limiter.acquire().allowed());
    }

    @Test
    void retryAfterReportsMillisecondsUntilNextToken() {
        TokenBucketRateLimiter limiter = limiter(60); // 1 token / 1000 ms
        drain(limiter, 60);

        assertEquals(1000, limiter.acquire().retryAfter());

        advanceMs(400);
        assertEquals(600, limiter.acquire().retryAfter());
    }

    @Test
    void retryAfterIsHonoured() {
        TokenBucketRateLimiter limiter = limiter(7); // non-integer ms interval
        drain(limiter, 7);

        Result denied = limiter.acquire();
        assertFalse(denied.allowed());

        advanceMs(denied.retryAfter());
        assertTrue(limiter.acquire().allowed());
    }

    @Test
    void subMillisecondCallsStillAccumulateRefill() {
        // Regression: elapsed time used to be truncated to whole ms, so calls < 1 ms apart never refilled.
        TokenBucketRateLimiter limiter = limiter(60); // 1 token / 1000 ms
        drain(limiter, 60);

        int allowed = 0;
        // 2010 calls, 0.5 ms apart = 1005 ms total: enough for exactly one token. The extra 5 ms absorbs
        // floating-point rounding from summing 2000 tiny increments.
        for (int i = 0; i < 2010; i++) {
            advanceMs(0.5);
            if (limiter.acquire().allowed()) {
                allowed++;
            }
        }
        assertEquals(1, allowed);
    }

    @Test
    void neverExceedsCapacityAfterLongIdle() {
        TokenBucketRateLimiter limiter = limiter(3);
        advanceMs(TimeUnit.HOURS.toMillis(1));

        assertEquals(3.0, limiter.getTokens());
        drain(limiter, 3);
        assertFalse(limiter.acquire().allowed());
    }

    @Test
    void getTokensIncludesRefillSinceLastAcquire() {
        TokenBucketRateLimiter limiter = limiter(60);
        drain(limiter, 60);

        advanceMs(2500);
        assertEquals(2.5, limiter.getTokens(), 1e-9);
    }

    @Test
    void rejectsInvalidArguments() {
        assertThrows(IllegalArgumentException.class, () -> limiter(0));
        assertThrows(IllegalArgumentException.class, () -> limiter(-1));
        assertThrows(NullPointerException.class,
                () -> new TokenBucketRateLimiter(null, EndpointType.READ, 1));
        assertThrows(NullPointerException.class,
                () -> new TokenBucketRateLimiter("c", null, 1));
    }

    @Test
    void exposesConfiguration() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter("client-9", EndpointType.WRITE, 10);
        assertEquals("client-9", limiter.getClientId());
        assertEquals(EndpointType.WRITE, limiter.getEndpointType());
        assertEquals(10, limiter.getCapacity());
    }

    @Test
    void concurrentCallersNeverGetMoreThanCapacity() throws Exception {
        int capacity = 100;
        int threads = 16;
        int callsPerThread = 50;
        TokenBucketRateLimiter limiter = limiter(capacity); // clock frozen: no refill

        AtomicInteger allowed = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            try {
                for (int t = 0; t < threads; t++) {
                    pool.submit(() -> {
                        start.await();
                        for (int i = 0; i < callsPerThread; i++) {
                            if (limiter.acquire().allowed()) {
                                allowed.incrementAndGet();
                            }
                        }
                        return null;
                    });
                }
                start.countDown();
                pool.shutdown();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
        }
        assertEquals(capacity, allowed.get());
    }

    private static void drain(TokenBucketRateLimiter limiter, int n) {
        for (int i = 0; i < n; i++) {
            assertTrue(limiter.acquire().allowed());
        }
    }
}
