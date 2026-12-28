package com.example.voucherflow;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * One row per scheduled SQL POST. Only relative times, machine clocks and fixed labels leave the
 * driver.
 */
final class CapacityTimeline {
    record Hop(
            long peerMs,
            long endMs,
            long socketUs,
            long connectUs,
            long finishUs,
            long headersUs,
            long gatewayMs,
            long appMs,
            String app,
            String admission) {}

    static Hop capture(GatewayHttpTransport.Reply reply) {
        var h = reply.headers();
        return new Hop(
                reply.sent(),
                reply.received(),
                h.firstValueAsLong("x-p0-socket-us").orElseThrow(),
                h.firstValueAsLong("x-p0-connect-us").orElse(-1),
                h.firstValueAsLong("x-p0-finish-us").orElseThrow(),
                h.firstValueAsLong("x-p0-headers-us").orElseThrow(),
                h.firstValueAsLong("x-vf-gateway-at").orElseThrow(),
                h.firstValueAsLong("x-vf-app-at").orElseThrow(),
                h.firstValue("x-vf-app-timing").orElseThrow(),
                h.firstValue("x-vf-admission-us").orElseThrow());
    }

    static int write(Path file, List<SqlCapacityExercise.Attempt> plan, long start)
            throws IOException {
        int recorded = 0;
        try (var out = Files.newBufferedWriter(file)) {
            out.write(
                    "flow,plannedUs,checkedUs,sentUs,receivedUs,releasedUs,outcome,peerMs,endMs,socketUs,"
                            + "connectUs,finishUs,headersUs,gatewayMs,appMs,sessionUs,permitUs,borrowUs,commitUs,"
                            + "beforeAdmissionUs,admissionUs,afterAdmissionUs\n");
            for (var a : plan) {
                if (a.rate == 0) continue;
                var h = a.hop;
                out.write(
                        a.flow
                                + ","
                                + micros(a.offset)
                                + ","
                                + micros(a.checked - start)
                                + ","
                                + relative(a.sent, start)
                                + ","
                                + relative(a.received, start)
                                + ","
                                + relative(a.released, start)
                                + ","
                                + a.outcome);
                if (h == null) {
                    out.write(",".repeat(15));
                } else {
                    out.write(
                            ","
                                    + h.peerMs
                                    + ","
                                    + h.endMs
                                    + ","
                                    + h.socketUs
                                    + ","
                                    + h.connectUs
                                    + ","
                                    + h.finishUs
                                    + ","
                                    + h.headersUs
                                    + ","
                                    + h.gatewayMs
                                    + ","
                                    + h.appMs
                                    + ","
                                    + h.app
                                    + ","
                                    + h.admission);
                    recorded++;
                }
                out.newLine();
            }
        }
        return recorded;
    }

    private static long micros(long ns) {
        return TimeUnit.NANOSECONDS.toMicros(ns);
    }

    private static String relative(long time, long start) {
        return time == 0 ? "" : Long.toString(micros(time - start));
    }
}
