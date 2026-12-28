package com.example.voucherflow.identity;

import com.example.voucherflow.common.ApiResponse;
import com.example.voucherflow.common.PageQuery;
import com.example.voucherflow.common.PageResult;
import com.example.voucherflow.identity.StoreAdministration.Change;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/admin")
public class StoreAdminController {
    public record StoreRequest(@NotBlank @Size(max = 128) String name) {}

    public record ClerkRequest(
            @NotBlank @Pattern(regexp = "[A-Za-z0-9._-]{4,50}") String username,
            @NotBlank @Size(min = 8, max = 72) String password) {}

    public record Created(String id) {}

    public record TransferRequest(
            @Positive long targetStoreId, @NotBlank @Size(max = 200) String reason) {}

    public record DisableRequest(@NotBlank @Size(max = 200) String reason) {}

    private final StoreAdministration stores;

    public StoreAdminController(StoreAdministration stores) {
        this.stores = stores;
    }

    @PostMapping("/stores")
    @ResponseStatus(HttpStatus.CREATED)
    public ApiResponse<Created> create(@Valid @RequestBody StoreRequest request) {
        return ApiResponse.ok(new Created(stores.createStore(request.name())));
    }

    @PostMapping("/stores/{storeId}/clerks")
    @ResponseStatus(HttpStatus.CREATED)
    public ApiResponse<Created> createClerk(
            @PathVariable @Positive long storeId, @Valid @RequestBody ClerkRequest request) {
        return ApiResponse.ok(
                new Created(stores.createClerk(storeId, request.username(), request.password())));
    }

    @PostMapping("/stores/{storeId}/clerks/{clerkId}/transfer")
    public ApiResponse<Change> transfer(
            @PathVariable @Positive long storeId,
            @PathVariable @Positive long clerkId,
            @Valid @RequestBody TransferRequest request) {
        return ApiResponse.ok(
                stores.transfer(storeId, clerkId, request.targetStoreId(), request.reason()));
    }

    @PostMapping("/stores/{storeId}/clerks/{clerkId}/disable")
    public ApiResponse<Change> disable(
            @PathVariable @Positive long storeId,
            @PathVariable @Positive long clerkId,
            @Valid @RequestBody DisableRequest request) {
        return ApiResponse.ok(stores.disable(storeId, clerkId, request.reason()));
    }

    @GetMapping("/clerks/{clerkId}/audit")
    public ApiResponse<PageResult<Change>> audit(
            @PathVariable @Positive long clerkId,
            @RequestParam(defaultValue = "0") long afterId,
            @RequestParam(defaultValue = "20") int size) {
        return ApiResponse.ok(stores.audit(clerkId, new PageQuery(afterId, size)));
    }
}
