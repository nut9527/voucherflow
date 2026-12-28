"""使用现有的 k6 领券脚本压测临时供应商环境。需要 Python 3.10 或更高版本。"""

import argparse
from collections import Counter
import concurrent.futures
import datetime as dt
import hashlib
import http.cookiejar
import json
import math
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
import uuid


ROOT = Path(__file__).resolve().parents[2]
IMAGES = ["compose.yaml", "deploy/compose.container.yaml", "perf/scenarios/supplier-load.compose.yaml"]
SECRET_NAMES = ("DB_PASSWORD", "MYSQL_ROOT_PASSWORD", "SUPPLIER_DB_PASSWORD",
                "SUPPLIER_MYSQL_ROOT_PASSWORD", "SUPPLIER_API_TOKEN", "SUPPLIER_CALLBACK_SECRET",
                "DEMO_ADMIN_PASSWORD", "DEMO_USER_PASSWORD", "CLAIM_TICKET_SECRET")


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


class Stack:
    def __init__(self, private, output):
        self.project = "vf-supplier-load-" + uuid.uuid4().hex[:16]
        # 每次实验使用独立的 Compose 项目和凭证，避免复用开发环境的配置。
        self.settings = {"VF_" + key: secrets.token_hex(20) for key in SECRET_NAMES}
        self.env = {k: v for k, v in os.environ.items() if not k.startswith(("VF_", "COMPOSE_"))}
        self.env.update(self.settings)
        self.artifacts = {}
        for key, source in [("APP", "target/voucherflow.jar"), ("SUPPLIER", "supplier-simulator/target/supplier-simulator.jar")]:
            jar = private / (key.lower() + ".jar")
            shutil.copyfile(ROOT / source, jar)
            self.artifacts[key.lower()] = hashlib.sha256(jar.read_bytes()).hexdigest()
            self.env[f"VF_LOAD_{key}_JAR"] = jar.as_posix()
        self.inputs = private / "inputs"
        self.inputs.mkdir()
        self.env.update(VF_LOAD_PRIVATE=self.inputs.as_posix(), VF_LOAD_OUTPUT=output.as_posix())
        empty = private / "empty.env"
        empty.touch()
        self.compose = ["docker", "compose", "--project-directory", str(ROOT), "--env-file", str(empty),
                        "-p", self.project, "--profile", "linux"]
        for file in IMAGES:
            self.compose.extend(["-f", str(ROOT / file)])
        self.output = output

    def cmd(self, *args, check=True, timeout=90, stdin=None):
        p = subprocess.run([*self.compose, *args], env=self.env, input=stdin, timeout=timeout,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
        if check and p.returncode:
            msg = p.stderr.strip()[-900:]
            for private_value in self.settings.values():
                msg = msg.replace(private_value, "[redacted]")
            raise RuntimeError(f"compose {args[0]} failed ({p.returncode}): {msg}")
        return p.stdout.strip()

    def sql(self, service, query):
        # 数据库凭证取自容器环境，查询通过标准输入传入。
        raw = self.cmd("exec", "-T", service, "sh", "-c",
                       'MYSQL_PWD="$MYSQL_PASSWORD" exec mysql -NBr -u "$MYSQL_USER" "$MYSQL_DATABASE"',
                       stdin=query + "\n", timeout=15)
        return [line.split("\t") for line in raw.splitlines()]

    def start(self):
        print("Starting isolated MySQL, Redis, RocketMQ and supplier...", flush=True)
        self.cmd("up", "-d", "--pull", "never", "--no-build", "mysql", "supplier-db", "redis", "broker", "supplier")
        deadline = time.monotonic() + 70
        while "voucherflow-broker" not in self.cmd("exec", "-T", "broker", "sh", "mqadmin",
                "clusterList", "-n", "namesrv:9876", check=False):
            if time.monotonic() > deadline:
                raise TimeoutError("Isolated broker registration timed out")
            time.sleep(1)
        self.cmd("exec", "-T", "broker", "sh", "mqadmin", "updateTopic", "-n", "namesrv:9876",
                     "-c", "VoucherFlowCluster", "-t", "vf_claim_requests", "-a", "+message.type=NORMAL")
        self.cmd("exec", "-T", "broker", "sh", "mqadmin", "updateSubGroup", "-n", "namesrv:9876",
                     "-c", "VoucherFlowCluster", "-g", "vf_claim_workers", "-m", "true", "-r", "5")
        self.cmd("exec", "-T", "broker", "sh", "mqadmin", "resetOffsetByTime", "-n", "namesrv:9876",
                 "-t", "vf_claim_requests", "-g", "vf_claim_workers", "-s", "0")
        self.cmd("up", "-d", "--pull", "never", "--no-build", "app")
        self.base = "http://" + self.cmd("port", "app", "8080")
        self.supplier = "http://" + self.cmd("port", "supplier", "8090")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(self.base + "/actuator/health/readiness", timeout=2) as response:
                    if json.load(response)["status"] == "UP":
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError("Isolated API readiness timed out")
        self.cmd("up", "-d", "--no-build", "--pull", "never", "worker")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            health = self.cmd("exec", "-T", "worker", "bash", "-c",
                    "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /actuator/health/readiness HTTP/1.0\\r\\n\\r\\n' >&3 && head -1 <&3",
                    check=False, timeout=5)
            if health.split()[1:2] == ["200"]:
                return
            time.sleep(1)
        raise TimeoutError("Isolated worker readiness timed out")


class Admin:
    def __init__(self, stack):
        self.base = stack.base
        self.client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.csrf = {}
        self.refresh_csrf()
        form = urllib.parse.urlencode(dict(username="admin-demo", password=stack.settings["VF_DEMO_ADMIN_PASSWORD"]))
        self.request("/api/auth/login", form.encode(), "application/x-www-form-urlencoded")
        self.refresh_csrf()

    def refresh_csrf(self):
        token = self.request("/api/auth/csrf")
        self.csrf = {token["headerName"]: token["token"]}

    def request(self, path, body=None, mime="application/json"):
        if body is not None and not isinstance(body, bytes):
            body = json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, body, headers={"Content-Type": mime, **self.csrf})
        with self.client.open(req, timeout=15) as response:
            return json.load(response).get("data")


def input_events(file):
    rows = []
    if file.exists():
        for line in file.read_text(encoding="utf-8-sig").splitlines():
            if line.startswith("{"):
                rows.append(json.loads(line))
    return rows


def classify_inputs(events, scenario, campaign, count):
    starts, outcomes, anomalies = {}, {}, []
    for row in events:
        index = row.get("fixtureIndex")
        if (type(index) is not int or index not in range(count) or row.get("runId") != scenario
                or str(row.get("campaignId")) != str(campaign)):
            anomalies.append("unexpected fixture identity")
            continue
        if row.get("kind") == "START" and index not in starts and type(row.get("beginEpochMs")) is int:
            starts[index] = row["beginEpochMs"]
        elif (row.get("kind") == "RESULT" and index in starts and index not in outcomes
              and isinstance(row.get("category"), str) and type(row.get("httpStatus")) is int):
            outcomes[index] = row
        else:
            anomalies.append(f"duplicate, malformed or out-of-order record at fixture {index}")
    return starts, outcomes, anomalies


def observe(stack, campaign):
    return stack.sql("mysql", f"""
        SELECT u.username,o.id,o.request_no,o.status,
               CAST(UNIX_TIMESTAMP(o.created_at)*1000 AS UNSIGNED),
               IFNULL(CAST(UNIX_TIMESTAMP(o.completed_at)*1000 AS UNSIGNED),0),
               IFNULL(v.supplier_voucher_ref,'-'),o.job_state
        FROM fulfillment_orders o JOIN users u ON u.id=o.user_id
        LEFT JOIN user_vouchers v ON v.order_id=o.id WHERE o.campaign_id={campaign}
    """)


def analyze(stack, admin, scenario, campaign, count, seconds, directory, resume_ms, http_terminal, query_count,
            supplier_before, paused_states):
    events = input_events(directory / "requests.jsonl")
    starts, results, anomalies = classify_inputs(events, scenario, campaign, count)
    rows = observe(stack, campaign)
    start_ms = min(starts.values(), default=None)
    cutoff = start_ms + seconds * 1000 if start_ms is not None else None
    cohort, delays, refs = [], [], {}
    input_matches = True
    for username, order, request, status, created, completed, ref, job in rows:
        idx = int(username.split("-")[-1])
        created, completed = int(created), int(completed)
        if results.get(idx, {}).get("orderId") != str(order) or http_terminal.get(str(order)) != status:
            input_matches = False
        if status == "FULFILLED" and idx in starts:
            delays.append(completed - starts[idx])
        if ref != "-":
            refs[str(uuid.UUID(request))] = ref
        # 只跟踪恢复时已建单且尚未结束的订单，后续新单另计。
        if resume_ms and created <= resume_ms and (completed > resume_ms or not completed):
            cohort.append(completed)
    # 按原请求号逐笔比对两库券号，再用供应商券数的增量检查是否多发。
    remote = {}
    for offset in range(0, len(rows), 250):
        request_ids = ",".join("'" + str(uuid.UUID(r[2])) + "'" for r in rows[offset:offset + 250])
        remote.update(stack.sql("supplier-db", f"SELECT request_no,voucher_ref FROM supplier_vouchers WHERE request_no IN ({request_ids})"))
    supplier_delta = int(stack.sql("supplier-db", "SELECT COUNT(*) FROM supplier_vouchers")[0][0]) - supplier_before
    inventory = admin.request(f"/api/admin/campaigns/{campaign}/stats")
    summary = json.loads((directory / "summary.json").read_text(encoding="utf-8"))
    dropped = int(summary["metrics"].get("dropped_iterations", {}).get("values", {}).get("count", 0))
    accepted = sum(r["category"] == "accepted" and r["httpStatus"] == 202 for r in results.values())
    ends = [int(r[5]) for r in rows if r[3] == "FULFILLED"]
    # 出券吞吐分别按固定进单窗口和包含最后一单出券的完整窗口统计。
    end_ms = max([cutoff, *ends]) if cutoff is not None else None
    completed_in_window = sum(t <= cutoff for t in ends) if cutoff is not None else 0
    unresolved = (sum(int(r[4]) <= cutoff and (not int(r[5]) or int(r[5]) > cutoff) for r in rows)
                  if cutoff is not None else None)
    drained_at = max(cohort) if cohort and all(cohort) else None
    inventory_ok = (inventory["consistent"] and all(inventory[k] == count for k in
                    ("issuedStock", "reserveCount", "confirmCount", "fulfilledCount", "voucherCount"))
                    and all(inventory[k] == 0 for k in ("reservedStock", "availableStock", "releaseCount", "brokenLinks")))
    valid = (accepted == count and len(starts) == count and len(rows) == count and len(refs) == count
             and len(delays) == count and min(delays) >= 0 and dropped == 0 and refs == remote and input_matches
             and inventory_ok and supplier_delta == count and not anomalies)
    arrivals_after_resume = sum(int(r[4]) > resume_ms for r in rows) if resume_ms else None
    racing_arrivals = sum(resume_ms < int(r[4]) <= drained_at for r in rows) if drained_at else None
    if scenario == "worker":
        valid &= bool(paused_states["READY"] and cohort and drained_at and arrivals_after_resume
                      and racing_arrivals and cutoff is not None and drained_at < cutoff)
    elif scenario == "broker":
        valid &= bool(paused_states["DONE"] and arrivals_after_resume)
    samples = []
    for row in rows:
        index = int(row[0].split("-")[-1])
        samples.append(dict(fixture=index, requestEpochMs=starts.get(index), createdEpochMs=int(row[4]),
                            completedEpochMs=int(row[5]) or None, state=row[3], observedHttpState=http_terminal.get(str(row[1]))))
    save(directory / "order-samples.json", samples)
    return dict(scenario=scenario, planned=count, requestsStarted=len(starts), accepted=accepted, dropped=dropped,
                notStarted=count-len(starts), missingResults=len(starts)-len(results), inputAnomalies=anomalies,
                issued=len(delays), issuedPerSecondIncludingDrain=round(len(delays)*1000/(end_ms-start_ms),3) if end_ms else None,
                issuedPerSecondInArrivalWindow=round(completed_in_window/seconds,3),
                requestToIssueP95Ms=sorted(delays)[math.ceil(.95*len(delays))-1] if delays else None,
                pendingAtArrivalCutoff=unresolved, pendingAtResume=len(cohort) if resume_ms else None,
                recoveryCohortDrainMs=drained_at-resume_ms if drained_at else None,
                arrivalStartEpochMs=start_ms, resumeEpochMs=resume_ms, arrivalCutoffEpochMs=cutoff,
                admissionsAfterResume=arrivals_after_resume, admissionsDuringCohortDrain=racing_arrivals,
                lastObservedJobStatesBeforeResume=dict(paused_states),
                responseOutcomes=dict(Counter(r["category"] for r in results.values())),
                terminalHttpQueries=query_count, terminalOrdersObserved=len(http_terminal),
                orders=len(rows), localVouchers=len(refs), supplierVouchers=len(remote), supplierVoucherDelta=supplier_delta,
                matchedOrderAndVoucherReferences=(refs == remote and input_matches),
                inventory={k: inventory[k] for k in ("consistent","issuedStock","reservedStock","availableStock",
                                                       "reserveCount","confirmCount","releaseCount")},
                passed=valid)


def run_round(stack, admin, store, scenario, args):
    count = args.rate * args.seconds
    now = dt.datetime.now(dt.timezone.utc)
    draft = dict(name=f"Supplier load {scenario}", totalStock=count, startAt=(now-dt.timedelta(minutes=1)).isoformat(),
                 endAt=(now+dt.timedelta(hours=1)).isoformat(), redeemEndAt=(now+dt.timedelta(days=1)).isoformat(),
                 fulfillmentMode="SUPPLIER", supplierId="simulator", contractVersion="v1", productCode="course")
    draft.update(storeId=store, redeemableItem="Coffee", usageRules="One drink per coupon")
    campaign = int(admin.request("/api/admin/campaigns", draft)["id"])
    admin.request(f"/api/admin/campaigns/{campaign}/publish", {})
    users = [f"perf-{scenario}-{i}" for i in range(count)]
    for offset in range(0, count, 250):
        names = " UNION ALL ".join("SELECT '" + u + "' AS username" for u in users[offset:offset + 250])
        stack.sql("mysql", f"""INSERT INTO users(username,password_hash,role)
            SELECT f.username,u.password_hash,'USER' FROM ({names}) f CROSS JOIN users u WHERE u.username='user-demo'""")
    save(stack.inputs / "accounts.json", [dict(username=u,password=stack.settings["VF_DEMO_USER_PASSWORD"],
                                               campaignId=str(campaign)) for u in users])
    folder = stack.output / scenario
    folder.mkdir()
    session_timeout = max(120, count + 30)
    run_timeout = args.seconds + 2 * session_timeout + 60
    load_args = ["run", "--rm", "--pull", "never", "--no-deps", "-T", "-e", "VF_BASE_URL=http://app:8080", "-e", f"VF_RUN_ID={scenario}",
                 "-e", f"VF_SUPPLIER_RATE={args.rate}", "-e", f"VF_ARRIVAL_SECONDS={args.seconds}", "-e",
                 f"VF_SESSION_TIMEOUT={session_timeout}s", "-e", f"VF_VUS={args.vus}", "-e", f"VF_MAX_VUS={args.max_vus}", "-e",
                 "VF_ACCOUNTS_FILE=/inputs/accounts.json", "-e", f"VF_CLAIM_SUMMARY=/results/{scenario}/summary.json",
                 "k6", "run", "--quiet", "--log-format", "raw", "--console-output",
                 f"/results/{scenario}/requests.jsonl", "/workspace/perf/scenarios/claim.js"]
    target = scenario if scenario in ("broker", "worker") else None
    supplier_before = int(stack.sql("supplier-db", "SELECT COUNT(*) FROM supplier_vouchers")[0][0])
    resume_ms, query_count = None, 0
    http_terminal = {}
    paused_states = Counter()
    post_load_deadline = None
    k6_failed = False
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        if target:
            stack.cmd("pause", target)
        try:
            print(f"{scenario}: starting {count} arrivals at {args.rate}/s", flush=True)
            runner = pool.submit(stack.cmd, *load_args, timeout=run_timeout)
            deadline = time.monotonic() + run_timeout + 40
            while time.monotonic() < deadline:
                rows = observe(stack, campaign)
                if target and rows:
                    first_created = min(int(r[4]) for r in rows)
                    if time.time()*1000 >= first_created + args.pause_seconds*1000:
                        # 恢复命令发出前读取数据库时间，与订单时间同源，恢复耗时包含命令执行时间。
                        paused_states.update(row[7] for row in rows)
                        resume_ms = int(stack.sql("mysql", "SELECT CAST(UNIX_TIMESTAMP(UTC_TIMESTAMP(3))*1000 AS UNSIGNED)")[0][0])
                        stack.cmd("unpause", target)
                        target = None
                # 管理员会话独立查单，k6 收到受理响应即可继续发起领取。
                for row in rows:
                    order_id = str(row[1])
                    if order_id not in http_terminal:
                        status = admin.request("/api/admin/fulfillments/" + order_id)["fulfillmentStatus"]
                        query_count += 1
                        if status in ("FULFILLED", "FAILED"):
                            http_terminal[order_id] = status
                if runner.done():
                    if post_load_deadline is None:
                        load_error = runner.exception()
                        if load_error and not (folder / "summary.json").exists():
                            raise load_error
                        k6_failed = load_error is not None
                        post_load_deadline = time.monotonic() + 35
                    if len(http_terminal) == count:
                        break
                    if time.monotonic() >= post_load_deadline:
                        break
                time.sleep(.25)
            if not runner.done():
                raise TimeoutError("Timed out waiting for k6 arrivals")
        finally:
            if target:
                stack.cmd("unpause", target)
    report = analyze(stack, admin, scenario, campaign, count, args.seconds, folder, resume_ms, http_terminal,
                     query_count, supplier_before, paused_states)
    report["k6Failed"] = k6_failed
    report["passed"] &= not k6_failed
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rate", type=int, default=2)
    p.add_argument("--seconds", type=int, default=18)
    p.add_argument("--pause-seconds", type=int, default=5)
    p.add_argument("--vus", type=int, default=10, help="k6 preallocated virtual users")
    p.add_argument("--max-vus", type=int, default=50, help="k6 maximum virtual users")
    p.add_argument("--run-demos", action="store_true", help="Run HTTP demos on the dedicated stack after measurement")
    args = p.parse_args()
    if args.rate < 1 or not 0 < args.pause_seconds < args.seconds or not 0 < args.vus <= args.max_vus:
        p.error("Use a positive arrival rate, 0 < pause-seconds < seconds, and 0 < vus <= max-vus.")
    parent = ROOT / ".local" / "perf"
    parent.mkdir(parents=True, exist_ok=True)
    output = parent / ("supplier-load-" + uuid.uuid4().hex[:12])
    output.mkdir()
    with tempfile.TemporaryDirectory(dir=parent, prefix="private-supplier-") as scratch:
        stack = Stack(Path(scratch), output)
        try:
            stack.start()
            admin = Admin(stack)
            store = admin.request("/api/admin/stores", {"name":"Load test coffee shop"})["id"]
            engine = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}"],
                                    capture_output=True, text=True, check=True, timeout=10)
            version, cpus, memory = engine.stdout.strip().split()
            report = dict(
                measuredAtUtc=dt.datetime.now(dt.timezone.utc).isoformat(),
                environment=dict(dockerVersion=version, dockerLogicalCpus=int(cpus), dockerMemoryBytes=int(memory),
                                 mysql="8.4", rocketmq="5.3.2", redis="7.4.2", k6="0.57.0", workerInstances=1),
                appJarSha256=stack.artifacts["app"], supplierJarSha256=stack.artifacts["supplier"],
                rate=args.rate, seconds=args.seconds, pauseSeconds=args.pause_seconds,
                preallocatedVus=args.vus, maxVus=args.max_vus, rounds=[])
            for scenario in ("normal","broker","worker"):
                row = run_round(stack, admin, store, scenario, args)
                report["rounds"].append(row)
                save(output / "report.json", report)
                print(f"{scenario}: passed={row['passed']}, accepted={row['accepted']}, issued={row['issued']}",flush=True)
            if args.run_demos:
                env = dict(stack.env, VF_DEMO_ADMIN_PASSWORD=stack.settings["VF_DEMO_ADMIN_PASSWORD"],
                           VF_DEMO_USER_PASSWORD=stack.settings["VF_DEMO_USER_PASSWORD"])
                for scenario in ("Flow", "Queued", "Supplier"):
                    extra = ["-SupplierUrl", stack.supplier] if scenario == "Supplier" else []
                    subprocess.run(["pwsh", "-NoProfile", "-File", str(ROOT / "scripts" / "demo.ps1"),
                                    "-Scenario", scenario, "-BaseUrl", stack.base, *extra],
                                   env=env, cwd=ROOT, check=True, timeout=180)
            if not all(r["passed"] for r in report["rounds"]):
                raise RuntimeError("One or more round assertions failed; see report.json")
        finally:
            stack.cmd("down", "--volumes", "--timeout", "4", timeout=75)
            print(f"Run output: {output}", flush=True)


if __name__ == "__main__":
    main()
