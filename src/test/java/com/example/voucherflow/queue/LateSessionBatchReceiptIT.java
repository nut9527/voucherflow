package com.example.voucherflow.queue;

import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;

@Import(ClaimBatchReceiptIT.Fixture.class)
@TestPropertySource(properties = "voucherflow.redis-inbox-early-touch=false")
class LateSessionBatchReceiptIT extends ClaimBatchReceiptIT {}
