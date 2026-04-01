package com.example.streaming;

import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class StreamLoggingSupport {

    private static final Logger log = LoggerFactory.getLogger(StreamLoggingSupport.class);

    public <T> Flux<T> logInbound(String streamName, Flux<T> source) {
        AtomicLong counter = new AtomicLong();
        return source
                .doOnSubscribe(subscription -> log.info("[{}] inbound subscribed", streamName))
                .doOnNext(item -> log.info("[{}] inbound chunk {} -> {}", streamName, counter.incrementAndGet(),
                        sanitize(item)))
                .doOnComplete(() -> log.info("[{}] inbound completed", streamName))
                .doOnCancel(() -> log.warn("[{}] inbound cancelled", streamName))
                .doOnError(error -> log.error("[{}] inbound error: {}", streamName, error.toString(), error));
    }

    public <T> Flux<T> logOutbound(String streamName, Flux<T> source) {
        AtomicLong counter = new AtomicLong();
        return source
                .doOnSubscribe(subscription -> log.info("[{}] outbound subscribed", streamName))
                .doOnNext(item -> log.info("[{}] outbound chunk {} -> {}", streamName, counter.incrementAndGet(),
                        sanitize(item)))
                .doOnComplete(() -> log.info("[{}] outbound completed", streamName))
                .doOnCancel(() -> log.warn("[{}] outbound cancelled", streamName))
                .doOnError(error -> log.error("[{}] outbound error: {}", streamName, error.toString(), error));
    }

    public <T> Mono<T> logOutbound(String streamName, Mono<T> source) {
        return source
                .doOnSubscribe(subscription -> log.info("[{}] outbound mono subscribed", streamName))
                .doOnSuccess(item -> log.info("[{}] outbound mono success -> {}", streamName, sanitize(item)))
                .doOnCancel(() -> log.warn("[{}] outbound mono cancelled", streamName))
                .doOnError(error -> log.error("[{}] outbound mono error: {}", streamName, error.toString(), error));
    }

    private String sanitize(Object value) {
        if (value == null) {
            return "<null>";
        }
        return value.toString().replace("\n", "\\n").replace("\r", "\\r");
    }
}
