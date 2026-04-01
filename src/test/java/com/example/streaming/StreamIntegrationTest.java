package com.example.streaming;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.reactive.server.FluxExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
class StreamIntegrationTest {

    @LocalServerPort
    private int port;

    private WebTestClient webTestClient;

    @BeforeEach
    void setUp() {
        this.webTestClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .responseTimeout(Duration.ofSeconds(10))
                .build();
    }

    @Test
    void actuatorHealthEndpointReturnsUp() {
        webTestClient.get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP");
    }

    @Test
    void openApiDocsAreAvailable() {
        webTestClient.get()
                .uri("/v3/api-docs")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.info.title").isEqualTo("Gateway Streaming Demo API")
                .jsonPath("$.paths['/stream/text']").exists();

        webTestClient.get()
                .uri("/swagger-ui/index.html")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void textStreamEmitsIncrementalEvents() {
        FluxExchangeResult<String> result = webTestClient.get()
                .uri("/stream/text?count=3")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .returnResult(String.class);

        StepVerifier.create(result.getResponseBody().take(3))
                .expectNextMatches(value -> value.startsWith("tick-0"))
                .expectNextMatches(value -> value.startsWith("tick-1"))
                .expectNextMatches(value -> value.startsWith("tick-2"))
                .verifyComplete();
    }

    @Test
    void ndjsonStreamEmitsIncrementalObjects() {
        FluxExchangeResult<Map> result = webTestClient.get()
                .uri("/stream/ndjson?count=2")
                .accept(MediaType.APPLICATION_NDJSON)
                .exchange()
                .expectStatus().isOk()
                .returnResult(Map.class);

        StepVerifier.create(result.getResponseBody().take(2))
                .assertNext(item -> {
                    assert "0".equals(String.valueOf(item.get("sequence")));
                    assert "ndjson-0".equals(item.get("message"));
                })
                .assertNext(item -> {
                    assert "1".equals(String.valueOf(item.get("sequence")));
                    assert "ndjson-1".equals(item.get("message"));
                })
                .verifyComplete();
    }

    @Test
    void textStreamCanReturnEmptyWhenCountIsZero() {
        FluxExchangeResult<String> result = webTestClient.get()
                .uri("/stream/text?count=0")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .returnResult(String.class);

        StepVerifier.create(result.getResponseBody())
                .verifyComplete();
    }

    @Test
    void textStreamCanReturnEmptyWhenDurationIsZero() {
        FluxExchangeResult<String> result = webTestClient.get()
                .uri("/stream/text?duration=0ms")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .returnResult(String.class);

        StepVerifier.create(result.getResponseBody())
                .verifyComplete();
    }

    @Test
    void echoReturnsTransformedChunks() {
        Flux<String> body = Flux.just("alpha\n", "beta\n", "gamma\n")
                .delayElements(Duration.ofMillis(5));

        FluxExchangeResult<String> result = webTestClient.post()
                .uri("/stream/echo")
                .contentType(MediaType.TEXT_PLAIN)
                .body(body, String.class)
                .exchange()
                .expectStatus().isOk()
                .returnResult(String.class);

        StepVerifier.create(result.getResponseBody().take(3))
                .expectNext("echo[0]=ALPHA")
                .expectNext("echo[1]=BETA")
                .expectNext("echo[2]=GAMMA")
                .verifyComplete();
    }

    @Test
    void aggregateReturnsSummary() {
        Flux<String> body = Flux.just("alpha\n", "beta\n", "gamma\n");

        webTestClient.post()
                .uri("/stream/aggregate")
                .contentType(MediaType.TEXT_PLAIN)
                .body(body, String.class)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.chunkCount").isEqualTo(3)
                .jsonPath("$.combined").isEqualTo("alpha|beta|gamma");
    }
}
