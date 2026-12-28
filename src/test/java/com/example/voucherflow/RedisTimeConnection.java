package com.example.voucherflow;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

/**
 * One connection to the disposable Redis fixture. Keep TIME probes off the application event loop.
 * Every observation still goes through the same phase, intersection and outer-bound checks.
 */
final class RedisTimeConnection implements AutoCloseable {
    private static final byte[] TIME = "*1\r\n$4\r\nTIME\r\n".getBytes(StandardCharsets.US_ASCII);
    private final Socket socket = new Socket();
    private final BufferedReader input;

    RedisTimeConnection(String host, int port) throws IOException {
        try {
            socket.connect(new InetSocketAddress(host, port), 1000);
            socket.setSoTimeout(1000);
            socket.setTcpNoDelay(true);
            input =
                    new BufferedReader(
                            new InputStreamReader(
                                    socket.getInputStream(), StandardCharsets.US_ASCII));
        } catch (IOException failure) {
            socket.close();
            throw failure;
        }
    }

    long micros() throws IOException {
        try {
            socket.getOutputStream().write(TIME);
            return parse(input);
        } catch (IOException failure) {
            // Never pair a late response with the following sample.
            close();
            throw failure;
        }
    }

    static long parse(BufferedReader input) throws IOException {
        if (!"*2".equals(input.readLine())) throw new IOException("Expected Redis TIME pair");
        long seconds = number(input);
        long fraction = number(input);
        if (fraction >= 1_000_000L) throw new IOException("Invalid Redis microsecond field");
        return seconds * 1_000_000L + fraction;
    }

    private static long number(BufferedReader input) throws IOException {
        String header = input.readLine();
        String digits = input.readLine();
        if (digits == null
                || digits.isEmpty()
                || digits.length() > 12
                || !("$" + digits.length()).equals(header)
                || !digits.chars().allMatch(c -> c >= '0' && c <= '9'))
            throw new IOException("Invalid Redis TIME value");
        return Long.parseLong(digits);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
