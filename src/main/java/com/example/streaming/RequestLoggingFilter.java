package com.example.streaming;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

@Component
public class RequestLoggingFilter implements WebFilter {

    private static final Logger log = LoggerFactory.getLogger(RequestLoggingFilter.class);

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String requestId = request.getId();

        log.info("[{}] request started: {} {} headers={}", requestId, request.getMethod(), request.getURI(),
                request.getHeaders());

        exchange.getResponse().beforeCommit(() -> {
            log.info("[{}] response committing with status={}", requestId, exchange.getResponse().getStatusCode());
            return Mono.empty();
        });

        return chain.filter(exchange)
                .doOnCancel(() -> log.warn("[{}] request cancelled", requestId))
                .doOnError(error -> log.error("[{}] request failed: {}", requestId, error.toString(), error));
    }
}
