package com.dsy1107.ms_crud.venta;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import java.util.List;

public record VentaRequest(
        @NotBlank String storeId,
        @NotEmpty @Valid List<Item> items) {

    public record Item(@NotBlank String sku, int quantity) {}
}
