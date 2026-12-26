package com.api.rate.limiter.bucket;

import com.api.rate.limiter.EndpointType;
import com.api.rate.limiter.RateLimiter;
import com.api.rate.limiter.Result;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Token bucket that holds up to {@code capacity} tokens and refills {@code capacity} tokens per minute.
 * Thread-safe.
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private static final double NANOS_PER_MS = 1_000_000.0;

    private final String clientId;
    private final EndpointType endpointType;
    private final int capacity;
    private final double tokensPerNano;
    private final LongSupplier nanoClock;
    private double tokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(String clientId, EndpointType endpointType, int capacity) {
        this(clientId, endpointType, capacity, System::nanoTime);
    }

    TokenBucketRateLimiter(String clientId, EndpointType endpointType, int capacity, LongSupplier nanoClock) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0, was " + capacity);
        }
        this.clientId = Objects.requireNonNull(clientId, "clientId");
        this.endpointType = Objects.requireNonNull(endpointType, "endpointType");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.capacity = capacity;
        this.tokensPerNano = capacity / (double) TimeUnit.MINUTES.toNanos(1);
        this.tokens = capacity;
        this.lastRefillNanos = nanoClock.getAsLong();
    }

    /**
     * Takes one token if available. When denied, {@link Result#retryAfter()} is the number of
     * milliseconds until a token will be available.
     */
    @Override
    public synchronized Result acquire() {
        refill();
        if (tokens >= 1) {
            tokens -= 1;
            return new Result(true, 0);
        }
        long retryAfterMs = (long) Math.ceil((1 - tokens) / tokensPerNano / NANOS_PER_MS);
        return new Result(false, retryAfterMs);
    }

    private void refill() {
        long now = nanoClock.getAsLong();
        tokens = Math.min(capacity, tokens + (now - lastRefillNanos) * tokensPerNano);
        lastRefillNanos = now;
    }

    public String getClientId() {
        return clientId;
    }

    public EndpointType getEndpointType() {
        return endpointType;
    }

    /** Current token count, including tokens refilled since the last acquire. */
    public synchronized double getTokens() {
        refill();
        return tokens;
    }

    public int getCapacity() {
        return capacity;
    }
}
