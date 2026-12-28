package com.example.voucherflow;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import org.junit.jupiter.api.Test;

class RedisTimeConnectionTest {
    @Test
    void keepsMicrosecondPrecisionAcrossConsecutiveReplies() throws IOException {
        var input =
                new BufferedReader(
                        new StringReader(
                                "*2\r\n$10\r\n1797317739\r\n$6\r\n000123\r\n*2\r\n$2\r\n10\r\n$1\r\n4\r\n"));
        assertThat(RedisTimeConnection.parse(input)).isEqualTo(1_797_317_739_000_123L);
        assertThat(RedisTimeConnection.parse(input)).isEqualTo(10_000_004L);
    }

    @Test
    void truncatedMalformedAndOutOfRangeRepliesNeverBecomeSamples() {
        for (String reply :
                new String[] {
                    "",
                    "-ERR\r\n",
                    "*2\r\n$1\r\n0\r\n",
                    "*2\r\n$1\r\n12\r\n",
                    "*2\r\n$1\r\n?\r\n",
                    "*2\r\n$1\r\n1\r\n$7\r\n1000000\r\n"
                }) {
            assertThatThrownBy(
                            () ->
                                    RedisTimeConnection.parse(
                                            new BufferedReader(new StringReader(reply))))
                    .isInstanceOf(IOException.class);
        }
    }
}
