package com.api.rate.limiter;

public record Result(boolean allowed, long retryAfter) {
}
