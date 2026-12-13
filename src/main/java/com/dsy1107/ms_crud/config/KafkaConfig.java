package com.dsy1107.ms_crud.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Reintenta indefinidamente los fallos de consumo (por ejemplo, Postgres caido)
 * en lugar de saltear el registro y dejar la venta en PENDING para siempre.
 * Los mensajes ilegibles no llegan aca: el listener los descarta con log propio.
 */
@Configuration
public class KafkaConfig {

    @Bean
    public DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(2000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
