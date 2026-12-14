package com.example.indexing.dlq;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Manual DLQ reprocessing. Example:
 * <pre>curl -X POST "http://localhost:8080/admin/dlq/replay?maxRecords=100"</pre>
 * Runs synchronously and returns counts once the run ends (max records reached or the DLQ is empty).
 * GUESS: no authentication yet. Put this behind your internal network / auth before production.
 */
@RestController
@RequestMapping("/admin/dlq")
@ConditionalOnProperty(prefix = "app.dlq-replay", name = "enabled", havingValue = "true", matchIfMissing = true)
public class DlqReplayController {

    private final DlqReplayService service;
    private final DlqReplayProperties props;

    public DlqReplayController(DlqReplayService service, DlqReplayProperties props) {
        this.service = service;
        this.props = props;
    }

    @PostMapping("/replay")
    public ResponseEntity<?> replay(@RequestParam(required = false) Integer maxRecords) throws InterruptedException {
        int n = maxRecords == null ? props.defaultMaxRecords() : maxRecords;
        if (n < 1 || n > props.maxRecordsLimit()) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "maxRecords must be between 1 and " + props.maxRecordsLimit()));
        }
        return ResponseEntity.ok(service.replay(n));
    }

    @ExceptionHandler(DlqReplayService.ReplayAlreadyRunningException.class)
    public ResponseEntity<Map<String, String>> alreadyRunning(DlqReplayService.ReplayAlreadyRunningException e) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", e.getMessage()));
    }
}
