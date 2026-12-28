package com.example.voucherflow.queue;

import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;

/**
 * Exercise the same HTTP failure, replay and revocation cases with the dedicated session
 * connection.
 */
@TestPropertySource(properties = "voucherflow.load.isolated-session-redis=true")
@Import(ClaimReceiptRecoveryIT.Faults.class)
class IsolatedSessionReceiptRecoveryIT extends ClaimReceiptRecoveryIT {}
