package com.example.indexing.consumer;

import com.example.indexing.config.ThrottleProperties;
import com.example.indexing.decode.PayloadDecodersTest;
import com.example.indexing.order.OrderProcessor;
import com.example.indexing.throttle.Throttles;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderEventListenerTest {

    private final OrderProcessor processor = mock(OrderProcessor.class);
    private final Acknowledgment ack = mock(Acknowledgment.class);

    private static List<ConsumerRecord<String, byte[]>> batch(int n) {
        return IntStream.range(0, n)
                .mapToObj(i -> new ConsumerRecord<>("orders.json", 0, i, "k" + i, new byte[]{'{', '}'}))
                .toList();
    }

    private OrderEventListener listener(long dbBurst) {
        var open = new ThrottleProperties.Limit(false, 1, 1, 0);
        var db = new ThrottleProperties.Limit(true, 1, dbBurst, 0);
        return new OrderEventListener(new Throttles(new ThrottleProperties(open, db, open)), processor,
                PayloadDecodersTest.props());
    }

    @Test
    void processesTheWholeBatchThenCommits() throws Exception {
        listener(100).onBatch(batch(5), ack);
        verify(processor, times(5)).process(eq("orders.json"), any(), any());
        verify(ack).acknowledge();
        verify(ack, never()).nack(anyInt(), any(Duration.class));
    }

    @Test
    void whenTheDatabaseThrottleRunsOutTheRestOfTheBatchIsRedeliveredNotDropped() throws Exception {
        listener(2).onBatch(batch(5), ack);
        verify(processor, times(2)).process(any(), any(), any());
        verify(ack).nack(eq(2), any(Duration.class));       // records 2..4 go back to Kafka
        verify(ack, never()).acknowledge();
    }

    @Test
    void aFailingRecordIsReportedByIndexSoTheErrorHandlerCanDeadLetterIt() throws Exception {
        when(processor.process(any(), any(), any()))
                .thenReturn(null)
                .thenThrow(new InvalidPayloadException("bad", null));
        assertThatThrownBy(() -> listener(100).onBatch(batch(3), ack))
                .isInstanceOfSatisfying(BatchListenerFailedException.class,
                        e -> org.assertj.core.api.Assertions.assertThat(e.getIndex()).isEqualTo(1));
    }
}
