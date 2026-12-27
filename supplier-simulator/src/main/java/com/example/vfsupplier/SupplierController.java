package com.example.vfsupplier;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** 暴露供应商发放与查单接口，并在事务提交后注入响应丢失故障。 */
@RestController
public class SupplierController {
    private final SupplierIssueService service;
    private final DemoFaults faults;
    private final SupplierStatementService statements;

    public SupplierController(
            SupplierIssueService service, DemoFaults faults, SupplierStatementService statements) {
        this.service = service;
        this.faults = faults;
        this.statements = statements;
    }

    @PostMapping("/supplier/fulfillments")
    public SupplierDtos.Result issue(@Valid @RequestBody SupplierDtos.IssueRequest request) {
        var result = service.issue(request);
        faults.afterCommit();
        return result;
    }

    @GetMapping("/supplier/fulfillments/{requestNo}")
    public SupplierDtos.Result query(@PathVariable String requestNo) {
        return service.query(requestNo);
    }

    @GetMapping("/supplier/statements/{batchId}")
    public ResponseEntity<SupplierDtos.Statement> statement(
            @PathVariable UUID batchId,
            @RequestParam long fromMs,
            @RequestParam long untilMs,
            @RequestParam long afterLine,
            @RequestParam int limit) {
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(statements.page(batchId.toString(), fromMs, untilMs, afterLine, limit));
    }
}
