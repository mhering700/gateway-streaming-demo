package com.example.streaming;

import io.netty.handler.logging.LogLevel;
import org.springframework.boot.reactor.netty.NettyReactiveWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.netty.transport.logging.AdvancedByteBufFormat;

@Configuration
public class NettyServerConfig {

    @Bean
    WebServerFactoryCustomizer<NettyReactiveWebServerFactory> nettyCustomizer() {
        return factory -> factory.addServerCustomizers(server ->
                server.accessLog(true)
                        .wiretap(
                                "reactor.netty.http.server.HttpServer",
                                LogLevel.DEBUG,
                                AdvancedByteBufFormat.TEXTUAL
                        )
        );
    }
}
