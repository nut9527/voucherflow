package com.example.voucherflow.queue;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.stereotype.Component;

@Component
public class ClaimTickets {
    private final ClaimQueueProperties properties;

    public ClaimTickets(ClaimQueueProperties properties) {
        this.properties = properties;
    }

    public String sign(UUID claimId, long userId) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(
                    new SecretKeySpec(
                            properties.ticketSecret().getBytes(StandardCharsets.UTF_8),
                            "HmacSHA256"));
            byte[] signature =
                    mac.doFinal((claimId + ":" + userId).getBytes(StandardCharsets.US_ASCII));
            return Base64.getUrlEncoder().withoutPadding().encodeToString(signature);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException(ex);
        }
    }

    public boolean verifies(UUID id, long userId, String ticket) {
        return ticket != null
                && !properties.ticketSecret().isEmpty()
                && MessageDigest.isEqual(
                        sign(id, userId).getBytes(StandardCharsets.US_ASCII),
                        ticket.getBytes(StandardCharsets.US_ASCII));
    }
}
