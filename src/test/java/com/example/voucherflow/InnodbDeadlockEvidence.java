package com.example.voucherflow;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/** Only retain structured inbox lock metadata from the isolated MySQL server's latest deadlock. */
public final class InnodbDeadlockEvidence {
    private InnodbDeadlockEvidence() {}

    public record Report(
            String detectedAt, Integer victim, boolean complete, List<Participant> participants) {}

    public record Participant(
            int number,
            Long connectionId,
            String transactionId,
            String currentStatement,
            List<Lock> held,
            List<Lock> waiting) {}

    public record Lock(
            String table, String index, String mode, long space, long page, List<Integer> heaps) {
        boolean sameRecord(Lock other) {
            return space == other.space
                    && page == other.page
                    && table.equals(other.table)
                    && index.equals(other.index)
                    && heaps.stream().anyMatch(other.heaps::contains);
        }
    }

    private static final Pattern TIME =
            Pattern.compile("^(\\d{4}-\\d\\d-\\d\\d \\d\\d:\\d\\d:\\d\\d)\\b");
    private static final Pattern SECTION =
            Pattern.compile(
                    "\\*\\*\\* \\((\\d{1,5})\\) "
                            + "(TRANSACTION|HOLDS THE LOCK\\(S\\)|WAITING FOR THIS LOCK TO BE GRANTED):");
    private static final Pattern VICTIM =
            Pattern.compile("\\*\\*\\* WE ROLL BACK TRANSACTION \\((\\d{1,5})\\)");
    private static final Pattern TX = Pattern.compile("^TRANSACTION (\\d{1,20}),");
    private static final Pattern THREAD = Pattern.compile("^MySQL thread id (\\d{1,18}),");
    private static final Pattern SQL = Pattern.compile("(?i)^(INSERT|UPDATE|DELETE|SELECT)\\b");
    private static final Pattern RECORD =
            Pattern.compile(
                    "RECORD LOCKS space id (\\d{1,10}) page no (\\d{1,10}) "
                            + "n bits \\d+ index `?(PRIMARY|uk_claim_inbox_active_slot|uk_claim_inbox_campaign_user|"
                            + "ix_claim_inbox_campaign_due|ix_claim_inbox_due|ix_claim_inbox_free_slots)`? of table "
                            + "`voucherflow_test`\\.`(claim_inbox(?:_slots)?)` trx id (\\d{1,20}) lock[_ ]mode ([XS])"
                            + "( locks gap before rec| locks rec but not gap)?( insert intention)?(?: waiting)?");
    private static final Pattern HEAP = Pattern.compile("^Record lock, heap no (\\d{1,8}) ");

    public static Report parse(String status) {
        if (status == null) return null;
        boolean found = false, intact = true, nextSql = false;
        String detected = null;
        Integer victim = null;
        var participants = new ArrayList<Participant>();
        Participant current = null;
        List<Lock> locks = null;
        Lock record = null;
        for (String raw : (Iterable<String>) status.lines()::iterator) {
            String line = raw.strip();
            if (!found) {
                found = line.equals("LATEST DETECTED DEADLOCK");
                continue;
            }
            if (line.equals("TRANSACTIONS")) break;
            var rollback = VICTIM.matcher(line);
            if (rollback.matches()) {
                victim = Integer.valueOf(rollback.group(1));
                break;
            }
            var section = SECTION.matcher(line);
            if (section.matches()) {
                int number = Integer.parseInt(section.group(1));
                record = null;
                nextSql = false;
                if (section.group(2).equals("TRANSACTION")) {
                    current =
                            new Participant(
                                    number,
                                    null,
                                    null,
                                    "OTHER",
                                    new ArrayList<>(),
                                    new ArrayList<>());
                    participants.add(current);
                    locks = null;
                } else if (current != null && current.number == number) {
                    locks = section.group(2).startsWith("HOLDS") ? current.held : current.waiting;
                } else {
                    intact = false;
                }
                continue;
            }
            if (current == null) {
                var time = TIME.matcher(line);
                if (time.find()) detected = time.group(1);
            } else if (locks == null) {
                var tx = TX.matcher(line);
                var thread = THREAD.matcher(line);
                if (tx.find())
                    current =
                            new Participant(
                                    current.number,
                                    null,
                                    tx.group(1),
                                    "OTHER",
                                    current.held,
                                    current.waiting);
                else if (thread.find()) {
                    current =
                            new Participant(
                                    current.number,
                                    Long.valueOf(thread.group(1)),
                                    current.transactionId,
                                    "OTHER",
                                    current.held,
                                    current.waiting);
                    nextSql = true;
                } else if (nextSql && !line.isEmpty()) {
                    var sql = SQL.matcher(line);
                    if (sql.find())
                        current =
                                new Participant(
                                        current.number,
                                        current.connectionId,
                                        current.transactionId,
                                        sql.group(1).toUpperCase(Locale.ROOT),
                                        current.held,
                                        current.waiting);
                    nextSql = false;
                }
                participants.set(participants.size() - 1, current);
            } else if (line.startsWith("RECORD LOCKS") || line.startsWith("TABLE LOCK")) {
                var m = RECORD.matcher(line);
                if (!m.matches() || !m.group(5).equals(current.transactionId)) {
                    intact = false;
                    record = null;
                    continue;
                }
                String mode = m.group(6);
                if (m.group(7) != null)
                    mode += m.group(7).contains("before") ? ",GAP" : ",REC_NOT_GAP";
                if (m.group(8) != null) mode += ",INSERT_INTENTION";
                record =
                        new Lock(
                                m.group(4),
                                m.group(3),
                                mode,
                                Long.parseLong(m.group(1)),
                                Long.parseLong(m.group(2)),
                                new ArrayList<>());
                locks.add(record);
            } else if (record != null) {
                var heap = HEAP.matcher(line);
                if (heap.find()) record.heaps.add(Integer.valueOf(heap.group(1)));
            }
        }
        if (!found) return null;
        boolean complete =
                intact
                        && detected != null
                        && victim != null
                        && victim > 0
                        && victim <= participants.size()
                        && cycle(participants);
        return new Report(detected, victim, complete, List.copyOf(participants));
    }

    // InnoDB prints the cycle in order. Require the physical record on each edge, including the
    // closing edge.
    private static boolean cycle(List<Participant> participants) {
        int n = participants.size();
        if (n < 2) return false;
        var threads = new HashSet<Long>();
        var transactions = new HashSet<String>();
        boolean forward = true, backward = true;
        for (int i = 0; i < n; i++) {
            var p = participants.get(i);
            if (p.number != i + 1
                    || p.connectionId == null
                    || !threads.add(p.connectionId)
                    || p.transactionId == null
                    || !transactions.add(p.transactionId)
                    || p.waiting.size() != 1
                    || p.held.stream().anyMatch(lock -> lock.heaps.isEmpty())) return false;
            var waiting = p.waiting.getFirst();
            forward &= participants.get((i + 1) % n).held.stream().anyMatch(waiting::sameRecord);
            backward &=
                    participants.get((i + n - 1) % n).held.stream().anyMatch(waiting::sameRecord);
        }
        return forward || backward;
    }
}
