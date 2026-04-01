package com.example.streaming;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Contact;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    OpenAPI streamingOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("Gateway Streaming Demo API")
                        .version("1.0.0")
                        .description("Minimal Spring Boot WebFlux app for testing streaming and buffering behavior through an HTTP gateway.")
                        .contact(new Contact().name("Local Test App")))
                .servers(List.of(new Server().url("https://localhost:8443").description("Local TLS server")));
    }
}
