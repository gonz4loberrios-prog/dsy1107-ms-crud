package com.dsy1107.ms_crud.venta;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/ventas")
public class VentaController {

    private final VentaService service;

    public VentaController(VentaService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, Object> crear(
            @RequestHeader(value = "X-Customer-Id", defaultValue = "demo-user") String customerId,
            @Valid @RequestBody VentaRequest req) {
        return service.crear(customerId, req);
    }

    @GetMapping("/procesadas")
    public List<Map<String, Object>> procesadas(@RequestParam(required = false) String customerId) {
        return service.listarProcesadas(customerId);
    }

    @GetMapping("/{id}")
    public Map<String, Object> obtener(@PathVariable UUID id) {
        return service.obtener(id);
    }
}
