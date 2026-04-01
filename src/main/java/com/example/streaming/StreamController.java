package com.example.streaming;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
@Tag(name = "Streaming")
public class StreamController {

    private static final Pattern SIMPLE_DURATION_PATTERN = Pattern.compile("^(\\d+)(ms|s|m|h)$");

    private final Duration streamDelay;
    private final StreamLoggingSupport logging;

    public StreamController(@Value("${app.stream.delay:1s}") Duration streamDelay,
                            StreamLoggingSupport logging) {
        this.streamDelay = streamDelay;
        this.logging = logging;
    }

    @Operation(
            summary = "SSE text stream",
            description = "Emits one text event every second so you can observe whether intermediaries stream or buffer the response. Use the optional count or duration parameters to make the stream complete automatically."
    )
    @GetMapping(path = "/stream/text", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> textStream(@RequestParam(name = "count", required = false) Integer count,
                                   @RequestParam(name = "duration", required = false) String duration) {
        Flux<String> source = Flux.range(0, Integer.MAX_VALUE)
                .map(Long::valueOf)
                .delayElements(streamDelay)
                .map(index -> "tick-" + index + " " + Instant.now());
        return logging.logOutbound("stream-text", limitIfRequested(source, count, parseDuration(duration)));
    }

    @Operation(
            summary = "NDJSON stream",
            description = "Emits one NDJSON object every second. Use the optional count or duration parameters to make the stream complete automatically."
    )
    @GetMapping(path = "/stream/ndjson", produces = MediaType.APPLICATION_NDJSON_VALUE)
    public Flux<Map<String, Object>> ndjsonStream(@RequestParam(name = "count", required = false) Integer count,
                                                  @RequestParam(name = "duration", required = false) String duration) {
        Flux<Map<String, Object>> source = Flux.range(0, Integer.MAX_VALUE)
                .map(Long::valueOf)
                .delayElements(streamDelay)
                .map(index -> {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("sequence", index);
                    item.put("message", "ndjson-" + index);
                    item.put("timestamp", Instant.now().toString());
                    return item;
                });
        return logging.logOutbound("stream-ndjson", limitIfRequested(source, count, parseDuration(duration)));
    }

    @Operation(
            summary = "Echo streamed request chunks",
            description = "Accepts a text/plain Flux<String> body and streams transformed chunks back as they are received.",
            requestBody = @io.swagger.v3.oas.annotations.parameters.RequestBody(
                    required = true,
                    content = @Content(
                            mediaType = MediaType.TEXT_PLAIN_VALUE,
                            examples = @ExampleObject(value = "alpha\nbeta\ngamma\n")
                    )
            ),
            responses = @ApiResponse(
                    responseCode = "200",
                    description = "Streaming text/plain response",
                    content = @Content(mediaType = MediaType.TEXT_PLAIN_VALUE)
            )
    )
    @PostMapping(path = "/stream/echo", consumes = MediaType.TEXT_PLAIN_VALUE, produces = MediaType.TEXT_PLAIN_VALUE)
    public Flux<String> echo(@RequestBody Flux<String> chunks) {
        Flux<String> inbound = logging.logInbound("stream-echo", chunks);
        Flux<String> outbound = inbound.index()
                .map(tuple -> "echo[" + tuple.getT1() + "]=" + tuple.getT2().trim().toUpperCase() + "\n");
        return logging.logOutbound("stream-echo", outbound);
    }

    @Operation(
            summary = "Aggregate streamed request chunks",
            description = "Consumes a streamed text/plain body and returns a JSON summary after the request completes.",
            requestBody = @io.swagger.v3.oas.annotations.parameters.RequestBody(
                    required = true,
                    content = @Content(
                            mediaType = MediaType.TEXT_PLAIN_VALUE,
                            examples = @ExampleObject(value = "alpha\nbeta\ngamma\n")
                    )
            ),
            responses = @ApiResponse(
                    responseCode = "200",
                    description = "Aggregated JSON summary",
                    content = @Content(
                            mediaType = MediaType.APPLICATION_JSON_VALUE,
                            schema = @Schema(implementation = Map.class)
                    )
            )
    )
    @PostMapping(path = "/stream/aggregate", consumes = MediaType.TEXT_PLAIN_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public Mono<Map<String, Object>> aggregate(@RequestBody Flux<String> chunks) {
        Flux<String> inbound = logging.logInbound("stream-aggregate", chunks)
                .map(String::trim)
                .filter(value -> !value.isEmpty());

        Mono<Map<String, Object>> response = inbound.collectList()
                .map(this::toSummary);

        return logging.logOutbound("stream-aggregate", response);
    }

    private Map<String, Object> toSummary(List<String> chunks) {
        String joined = String.join("|", chunks);
        return Map.of(
                "chunkCount", chunks.size(),
                "combinedLength", joined.length(),
                "combined", joined,
                "receivedAt", Instant.now().toString()
        );
    }

    private <T> Flux<T> limitIfRequested(Flux<T> source, Integer count, Duration duration) {
        if (count == null) {
            return applyDurationLimit(source, duration);
        }
        if (count <= 0) {
            return Flux.empty();
        }
        return applyDurationLimit(source.take(count), duration);
    }

    private <T> Flux<T> applyDurationLimit(Flux<T> source, Duration duration) {
        if (duration == null) {
            return source;
        }
        if (duration.isZero() || duration.isNegative()) {
            return Flux.empty();
        }
        return source.take(duration);
    }

    private Duration parseDuration(String rawDuration) {
        if (rawDuration == null || rawDuration.isBlank()) {
            return null;
        }

        Matcher matcher = SIMPLE_DURATION_PATTERN.matcher(rawDuration.trim().toLowerCase());
        if (matcher.matches()) {
            long value = Long.parseLong(matcher.group(1));
            return switch (matcher.group(2)) {
                case "ms" -> Duration.ofMillis(value);
                case "s" -> Duration.ofSeconds(value);
                case "m" -> Duration.ofMinutes(value);
                case "h" -> Duration.ofHours(value);
                default -> throw new IllegalArgumentException("Unsupported duration unit: " + matcher.group(2));
            };
        }

        return Duration.parse(rawDuration.trim());
    }
}
