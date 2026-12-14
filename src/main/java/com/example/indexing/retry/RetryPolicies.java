package com.example.indexing.retry;

import com.example.indexing.consumer.InvalidPayloadException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Runs Aurora writes and publishes with their configured retry policy. Only transient failures are
 * retried: a poison message (bad payload, DB constraint violation) fails at once and goes to the DLQ.
 */
@Component
public class RetryPolicies {

    private static final Logger log = LoggerFactory.getLogger(RetryPolicies.class);

    private final RetryTemplate database;
    private final RetryTemplate publisher;

    public RetryPolicies(RetryProperties props) {
        this.database = template("database", props.database());
        this.publisher = template("publisher", props.publisher());
    }

    public <T> T database(String name, Retryable<T> action) {
        return run(database, name, action);
    }

    public <T> T publisher(String name, Retryable<T> action) {
        return run(publisher, name, action);
    }

    public static boolean isPoison(Throwable ex) {
        for (Throwable t = ex; t != null; t = t.getCause()) {
            if (t instanceof InvalidPayloadException || t instanceof DataIntegrityViolationException) {
                return true;
            }
        }
        return false;
    }

    static BackOff backOff(RetryProperties.Policy p) {
        int retries = p.maxAttempts() - 1;
        return switch (p.strategy()) {
            case FIXED -> new IncrementingBackOff(p.initialIntervalMs(), p.incrementMs(), retries);
            case EXPONENTIAL, EXPONENTIAL_JITTER -> {
                var b = new ExponentialBackOff(p.initialIntervalMs(), p.multiplier());
                b.setMaxInterval(p.maxIntervalMs());
                b.setMaxAttempts(retries);
                if (p.strategy() == RetryStrategy.EXPONENTIAL_JITTER) {
                    b.setJitter(p.jitterMs());
                }
                yield b;
            }
        };
    }

    private static RetryTemplate template(String what, RetryProperties.Policy p) {
        var template = new RetryTemplate(RetryPolicy.builder()
                .backOff(backOff(p))
                .predicate(ex -> !isPoison(ex))
                .build());
        template.setRetryListener(new RetryListener() {
            @Override
            public void onRetryFailure(RetryPolicy policy, Retryable<?> retryable, Throwable ex) {
                log.warn("{} attempt for {} failed, will retry: {}", what, retryable.getName(), ex.toString());
            }
        });
        return template;
    }

    private static <T> T run(RetryTemplate template, String name, Retryable<T> action) {
        try {
            return template.execute(new Retryable<>() {
                @Override
                public T execute() throws Throwable {
                    return action.execute();
                }

                @Override
                public String getName() {
                    return name;
                }
            });
        } catch (RetryException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            if (cause instanceof RuntimeException re) {
                throw re;
            }
            throw new IllegalStateException(cause);
        }
    }
}
