package com.example.voucherflow.identity;

import com.example.voucherflow.common.ApiResponse;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin/stores")
public class StoreAdminController {
    public record StoreRequest(@NotBlank @Size(max = 128) String name) {}

    public record ClerkRequest(
            @NotBlank @Pattern(regexp = "[A-Za-z0-9._-]{4,50}") String username,
            @NotBlank @Size(min = 8, max = 72) String password) {}

    public record Created(String id) {}

    private final StoreAdministration stores;

    public StoreAdminController(StoreAdministration stores) {
        this.stores = stores;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public ApiResponse<Created> create(@Valid @RequestBody StoreRequest request) {
        return ApiResponse.ok(new Created(stores.createStore(request.name())));
    }

    @PostMapping("/{storeId}/clerks")
    @ResponseStatus(HttpStatus.CREATED)
    public ApiResponse<Created> createClerk(
            @PathVariable @Positive long storeId, @Valid @RequestBody ClerkRequest request) {
        return ApiResponse.ok(
                new Created(stores.createClerk(storeId, request.username(), request.password())));
    }
}
