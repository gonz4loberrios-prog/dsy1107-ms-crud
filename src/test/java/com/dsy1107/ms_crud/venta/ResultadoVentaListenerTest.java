package com.dsy1107.ms_crud.venta;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class ResultadoVentaListenerTest {

    private static final String CORRELATION = "88888888-0000-4000-8000-000000000001";

    private final VentaEstadoService estados = org.mockito.Mockito.mock(VentaEstadoService.class);
    private final JsonMapper json = JsonMapper.builder().build();
    private final ResultadoVentaListener listener = new ResultadoVentaListener(estados, json);

    @Test
    void procesadaMarcaLaVentaConElTotal() {
        listener.procesada(record("ventas-procesadas",
                "{\"schemaVersion\":1,\"correlationId\":\"" + CORRELATION + "\",\"total\":54000.00}"));

        verify(estados).marcarProcesada(eq(CORRELATION),
                argThat(t -> t.compareTo(new BigDecimal("54000.00")) == 0));
        verify(estados, never()).marcarRechazada(any(), any());
    }

    @Test
    void rechazadaMarcaLaVentaConElMotivo() {
        listener.rechazada(record("ventas-rechazadas",
                "{\"schemaVersion\":1,\"correlationId\":\"" + CORRELATION
                        + "\",\"status\":\"REJECTED\",\"reason\":\"ITEMS_VACIO\"}"));

        verify(estados).marcarRechazada(CORRELATION, "ITEMS_VACIO");
        verify(estados, never()).marcarProcesada(any(), any());
    }

    @Test
    void jsonIlegibleSeOmiteSinTocarLaBase() {
        listener.procesada(record("ventas-procesadas", "{no es json"));

        verify(estados, never()).marcarProcesada(any(), any());
    }

    @Test
    void processedSinTotalSeOmite() {
        listener.procesada(record("ventas-procesadas",
                "{\"correlationId\":\"" + CORRELATION + "\"}"));

        verify(estados, never()).marcarProcesada(eq(CORRELATION), any());
    }

    private static ConsumerRecord<String, String> record(String topic, String valor) {
        return new ConsumerRecord<>(topic, 0, 0L, CORRELATION, valor);
    }
}
