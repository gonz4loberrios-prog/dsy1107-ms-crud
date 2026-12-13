package com.dsy1107.ms_crud.venta;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class VentaEstadoServiceTest {

    private static final UUID ID = UUID.fromString("88888888-0000-4000-8000-000000000001");

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final VentaEstadoService service = new VentaEstadoService(jdbc);

    @Test
    void procesadaActualizaSoloSiSiguePendiente() {
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1);

        service.marcarProcesada(ID.toString(), new BigDecimal("54000.00"));

        verify(jdbc).update(
                argThat(sql -> sql.contains("status = 'PENDING'") && sql.contains("processed_at = now()")),
                eq(new BigDecimal("54000.00")), eq(ID));
    }

    @Test
    void rechazadaGuardaElMotivo() {
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1);

        service.marcarRechazada(ID.toString(), "ITEMS_VACIO");

        verify(jdbc).update(anyString(), eq("ITEMS_VACIO"), eq(ID));
    }

    @Test
    void rechazadaSinMotivoUsaUnValorPorDefecto() {
        when(jdbc.update(anyString(), any(Object[].class))).thenReturn(1);

        service.marcarRechazada(ID.toString(), null);

        verify(jdbc).update(anyString(), eq("SIN_MOTIVO"), eq(ID));
    }

    @Test
    void correlationIdInvalidoNoTocaLaBase() {
        service.marcarProcesada("no-es-un-uuid", new BigDecimal("1000.00"));
        service.marcarRechazada(null, "ITEMS_VACIO");

        verify(jdbc, never()).update(anyString(), any(Object[].class));
    }
}
