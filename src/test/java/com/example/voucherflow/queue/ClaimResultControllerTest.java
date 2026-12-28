package com.example.voucherflow.queue;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.voucherflow.common.BusinessException;
import com.example.voucherflow.common.ErrorCode;
import com.example.voucherflow.identity.CurrentUser;
import com.example.voucherflow.queue.ClaimDecisions.Result;
import com.example.voucherflow.redemption.VoucherDtos;
import com.example.voucherflow.redemption.VoucherQueryService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

class ClaimResultControllerTest {
    private static final long OWNER = 8;
    private static final long CAMPAIGN = 12;
    private static final UUID ID = ClaimCommand.idFor(CAMPAIGN, OWNER);
    private static final String TICKET = "owner-ticket";
    private static final String WAIT_PATH = "/api/me/claims/{claimId}/wait";
    private static final Result FULFILLED =
            new Result(ID.toString(), "FULFILLED", "90", "91", null);

    private final CurrentUser user = mock(CurrentUser.class);
    private final ClaimTickets tickets = mock(ClaimTickets.class);
    private final ClaimDecisions decisions = mock(ClaimDecisions.class);
    private final ClaimStatusCache cache = mock(ClaimStatusCache.class);
    private final VoucherQueryService vouchers = mock(VoucherQueryService.class);
    private final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    private final ClaimResultWaiters waiters = new ClaimResultWaiters(1, metrics);
    private final ClaimResultDetails details =
            new ClaimResultDetails(
                    new ClaimStatusCache(mock(StringRedisTemplate.class), null, metrics, false, 1),
                    vouchers,
                    metrics,
                    1);
    private final ClaimResultWait wait =
            new ClaimResultWait(decisions, cache, waiters, details, metrics, 2, 8);
    private final ClaimResultController controller =
            new ClaimResultController(user, tickets, wait, true, false);
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        when(user.requireUserId()).thenReturn(OWNER);
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
    }

    @AfterEach
    void tearDown() {
        wait.shutdown();
        metrics.close();
    }

    @Test
    void rejectsMissingTicketAndAnotherOwnersTicketBeforeReadingStatus() {
        for (String ticket : new String[] {null, "different-owner"}) {
            assertThatThrownBy(() -> controller.waitForResult(ID, ticket, true))
                    .isInstanceOfSatisfying(
                            BusinessException.class,
                            ex -> assertThat(ex.code()).isEqualTo(ErrorCode.NOT_FOUND));
        }
        verifyNoInteractions(cache, decisions, vouchers);
    }

    @Test
    void readyOwnerSkipsRedispatchButMissStillChecksAfterRegistration() throws Exception {
        var inline = new ClaimResultController(user, tickets, wait, true, true);
        assertThatThrownBy(() -> inline.waitForResult(ID, "invalid", true))
                .isInstanceOf(BusinessException.class);
        verifyNoInteractions(cache, decisions, vouchers);
        mvc = MockMvcBuilders.standaloneSetup(inline).build();
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        when(cache.cachedTerminal(ID, OWNER))
                .thenReturn(Optional.of(FULFILLED), Optional.empty(), Optional.of(FULFILLED));
        mvc.perform(get(WAIT_PATH, ID).header("X-Claim-Ticket", TICKET))
                .andExpect(request().asyncNotStarted())
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store, private"))
                .andExpect(jsonPath("$.data.voucherId").value("91"));
        var pending =
                mvc.perform(get(WAIT_PATH, ID).header("X-Claim-Ticket", TICKET))
                        .andExpect(request().asyncStarted())
                        .andReturn();
        mvc.perform(asyncDispatch(pending))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.voucherId").value("91"));
        assertThat(metrics.get("vf.claim.result.wait.inline").counter().count()).isOne();
    }

    @Test
    void readsTerminalStateAgainAfterRegistration() throws Exception {
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        when(cache.cachedTerminal(ID, OWNER)).thenReturn(Optional.empty(), Optional.of(FULFILLED));
        var initial =
                mvc.perform(get(WAIT_PATH, ID).header("X-Claim-Ticket", TICKET))
                        .andExpect(request().asyncStarted())
                        .andReturn();

        mvc.perform(asyncDispatch(initial))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store, private"))
                .andExpect(header().doesNotExist("Retry-After"))
                .andExpect(jsonPath("$.data.status").value("FULFILLED"))
                .andExpect(jsonPath("$.data.voucher").doesNotExist());
        assertThat(metrics.get("vf.claim.result.wait.active").gauge().value()).isZero();
        verifyNoInteractions(decisions);
        verifyNoInteractions(vouchers);
    }

    @Test
    void includesOwnedDetailWhenRequestedAfterTheAsyncCheck() throws Exception {
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        when(cache.cachedTerminal(ID, OWNER)).thenReturn(Optional.of(FULFILLED));
        Instant issued = Instant.parse("2026-01-01T00:00:00Z");
        when(vouchers.ownedDetailForUser(91, OWNER))
                .thenReturn(
                        new VoucherDtos.Detail(
                                "91",
                                "90",
                                "12",
                                "campaign",
                                "UNUSED",
                                issued,
                                issued.plusSeconds(120),
                                null,
                                "23",
                                "shop",
                                "item",
                                "rules",
                                "code"));
        var initial =
                mvc.perform(
                                get(WAIT_PATH, ID)
                                        .param("includeVoucher", "true")
                                        .header("X-Claim-Ticket", TICKET))
                        .andExpect(request().asyncStarted())
                        .andReturn();

        mvc.perform(asyncDispatch(initial))
                .andExpect(status().isOk())
                .andExpect(header().string("Cache-Control", "no-store, private"))
                .andExpect(jsonPath("$.data.voucherId").value("91"))
                .andExpect(jsonPath("$.data.voucher.orderId").value("90"))
                .andExpect(jsonPath("$.data.voucher.storeId").value("23"))
                .andExpect(jsonPath("$.data.voucher.redemptionCode").value("code"));
        verify(vouchers).ownedDetailForUser(91, OWNER);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void verifiesFromTheOriginWhenTheCommitSignalIsLost(boolean inline) throws Exception {
        mvc =
                MockMvcBuilders.standaloneSetup(
                                new ClaimResultController(user, tickets, wait, true, inline))
                        .build();
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        when(cache.loadForWait(eq(ID), eq(OWNER), any()))
                .thenAnswer(
                        invocation -> invocation.<Supplier<Optional<Result>>>getArgument(2).get());
        when(decisions.find(ID, OWNER)).thenReturn(Optional.of(FULFILLED));
        Instant issued = Instant.parse("2026-01-01T00:00:00Z");
        when(vouchers.ownedDetailForUser(91, OWNER))
                .thenReturn(
                        new VoucherDtos.Detail(
                                "91",
                                "90",
                                "12",
                                "campaign",
                                "UNUSED",
                                issued,
                                issued.plusSeconds(120),
                                null,
                                "23",
                                "shop",
                                "item",
                                "rules",
                                "code"));
        var initial =
                mvc.perform(
                                get(WAIT_PATH, ID)
                                        .param("includeVoucher", "true")
                                        .header("X-Claim-Ticket", TICKET))
                        .andExpect(request().asyncStarted())
                        .andReturn();

        mvc.perform(asyncDispatch(initial))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.voucherId").value("91"))
                .andExpect(jsonPath("$.data.voucher.orderId").value("90"))
                .andExpect(jsonPath("$.data.voucher.redemptionCode").value("code"));
        verify(decisions).find(ID, OWNER);
        assertThat(metrics.get("vf.claim.result.wait.recheck").counter().count()).isOne();
    }

    @Test
    void commitSignalWakesTheWaiterBeforeTheDeadline() throws Exception {
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        var registered = new CountDownLatch(1);
        when(cache.cachedTerminal(ID, OWNER))
                .thenReturn(Optional.empty())
                .thenAnswer(
                        invocation -> {
                            registered.countDown();
                            return Optional.empty();
                        });
        when(cache.loadForWait(eq(ID), eq(OWNER), any())).thenReturn(Optional.of(FULFILLED));
        var initial =
                mvc.perform(get(WAIT_PATH, ID).header("X-Claim-Ticket", TICKET))
                        .andExpect(request().asyncStarted())
                        .andReturn();

        assertThat(registered.await(1, SECONDS)).isTrue();
        waiters.signal(ID);
        mvc.perform(asyncDispatch(initial))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.orderId").value("90"));
    }

    @Test
    void returnsTheSameClaimAndRetryHintWhenTheWaiterLimitIsReached() throws Exception {
        when(tickets.verifies(ID, OWNER, TICKET)).thenReturn(true);
        when(cache.enabled()).thenReturn(true);
        try (var occupied = waiters.register(UUID.randomUUID(), () -> {}).orElseThrow()) {
            var initial =
                    mvc.perform(
                                    get(WAIT_PATH, ID)
                                            .param("includeVoucher", "true")
                                            .header("X-Claim-Ticket", TICKET))
                            .andExpect(request().asyncStarted())
                            .andReturn();
            mvc.perform(asyncDispatch(initial))
                    .andExpect(status().isOk())
                    .andExpect(header().string("Retry-After", "1"))
                    .andExpect(jsonPath("$.data.status").value("QUEUED"))
                    .andExpect(jsonPath("$.data.claimId").value(ID.toString()))
                    .andExpect(jsonPath("$.data.voucher").doesNotExist());
        }
        verifyNoInteractions(vouchers);
    }
}
