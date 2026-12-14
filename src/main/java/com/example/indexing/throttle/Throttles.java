package com.example.indexing.throttle;

import com.example.indexing.config.ThrottleProperties;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Optional;

/**
 * The three limits, taken together before each record is processed. Taking every permit up front
 * means a record is never half-done (written to Aurora but not published) because of throttling.
 */
@Component
public class Throttles {

    private final List<Throttle> all;

    public Throttles(ThrottleProperties props) {
        this.all = List.of(new Throttle("consumer", props.consumer()),
                new Throttle("database", props.database()),
                new Throttle("publisher", props.publisher()));
    }

    /** Empty if every permit was granted, otherwise the throttle that said no. */
    public Optional<Throttle> acquireAll() throws InterruptedException {
        for (Throttle t : all) {
            if (!t.acquire()) {
                return Optional.of(t);
            }
        }
        return Optional.empty();
    }
}
