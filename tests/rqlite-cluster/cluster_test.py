#!/usr/bin/env python3
"""End-to-end tests for a 3-node stalwart-rqlite cluster (see compose.yaml).

Run on the Docker host (it talks to containers by their bridge IPs):

    python3 cluster_test.py bootstrap   # one-time setup of the cluster
    python3 cluster_test.py test [name ...]

Standard library only.
"""

import base64
import concurrent.futures
import imaplib
import json
import os
import smtplib
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from email.message import EmailMessage

HERE = os.path.dirname(os.path.abspath(__file__))
NODES = {1: "172.30.0.11", 2: "172.30.0.12", 3: "172.30.0.13"}
VIP = "172.30.0.100"
REDIS = "redis://172.30.0.5:6379"
DOMAIN = "example.com"
ADMIN = ("admin", os.environ.get("ADMIN_SECRET", "lab-admin-secret"))
USERS = {
    "alice": "Lab-Alice-rqlite-7391!",
    "bob": "Lab-Bob-rqlite-2846!",
}
DEBOUNCE = 3.0  # must match leaderDebounce in the data store settings
POLL = 0.5
RQLITE_URLS = ["http://127.0.0.1:4001"] + [f"http://{ip}:4001" for ip in NODES.values()]

TLS = ssl.create_default_context()
TLS.check_hostname = False
TLS.verify_mode = ssl.CERT_NONE


# --------------------------------------------------------------------- utils


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


class Failure(Exception):
    pass


def check(cond, msg):
    if not cond:
        raise Failure(msg)


def wait_until(fn, timeout, interval=0.5, what="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except Exception as err:  # noqa: BLE001 - keep polling
            last = err
        time.sleep(interval)
    raise Failure(f"timed out after {timeout}s waiting for {what} (last: {last!r})")


def sh(*args, check_rc=True):
    result = subprocess.run(args, capture_output=True, text=True, cwd=HERE, stdin=subprocess.DEVNULL)
    if check_rc and result.returncode != 0:
        raise Failure(f"{' '.join(args)} failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout


def compose(*args, check_rc=True):
    return sh("docker", "compose", "--profile", "stalwart", *args, check_rc=check_rc)


def http(method, url, body=None, auth=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if auth:
        token = base64.b64encode(f"{auth[0]}:{auth[1]}".encode()).decode()
        req.add_header("Authorization", f"Basic {token}")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        return resp.status, (json.loads(raw) if raw else None)


def jmap(node, auth, calls, using=None):
    body = {
        "using": using or ["urn:ietf:params:jmap:core", "urn:ietf:params:jmap:mail", "urn:stalwart:jmap"],
        "methodCalls": [[name, args, str(i)] for i, (name, args) in enumerate(calls)],
    }
    try:
        _, resp = http("POST", f"http://{NODES[node]}:8080/jmap", body, auth, timeout=30)
    except urllib.error.HTTPError as err:
        raise Failure(f"JMAP HTTP {err.code} on node{node}: {err.read()[:500]!r}") from None
    out = []
    for name, args, _ in resp["methodResponses"]:
        if name == "error":
            raise Failure(f"JMAP error on node{node}: {json.dumps(args)}")
        out.append(args)
    return out


def jmap_set_ok(result, what):
    for key in ("notCreated", "notUpdated", "notDestroyed"):
        if result.get(key):
            raise Failure(f"{what}: {key}: {json.dumps(result[key])}")
    return result


def healthy(node):
    try:
        status, _ = http("GET", f"http://{NODES[node]}:8080/healthz/live", timeout=3)
        return status == 200
    except Exception:  # noqa: BLE001
        return False


def rqlite_status(node):
    try:
        _, status = http("GET", f"http://{NODES[node]}:4001/status", timeout=3)
        return status
    except Exception:  # noqa: BLE001
        return None


def rqlite_leader():
    """Node number that rqlite itself says is the leader (None if no leader)."""
    leaders = []
    for node in NODES:
        status = rqlite_status(node)
        if status and status.get("store", {}).get("raft", {}).get("state") == "Leader":
            leaders.append(node)
    return leaders[0] if len(leaders) == 1 else None


def events(node):
    path = os.path.join(HERE, "state", f"sidecar{node}", "events.jsonl")
    try:
        with open(path) as fh:
            return [json.loads(line) for line in fh if line.strip()]
    except FileNotFoundError:
        return []


def event_marks():
    return {node: len(events(node)) for node in NODES}


def new_events(marks):
    return {node: events(node)[marks[node]:] for node in NODES}


def transitions(node, since=0):
    """Role changes reported to node's sidecar after index `since`."""
    evs = events(node)
    prev = evs[since - 1]["isLeader"] if since > 0 and len(evs) >= since else None
    out = []
    for ev in evs[since:]:
        if ev["isLeader"] != prev:
            out.append(ev)
        prev = ev["isLeader"]
    return out


def reported_roles():
    return {node: (evs[-1]["isLeader"] if (evs := events(node)) else None) for node in NODES}


def vip_owners():
    owners = []
    for node in NODES:
        out = compose("exec", "-T", f"net{node}", "ip", "-o", "-4", "addr", "show", "dev", "eth0", check_rc=False)
        if f" {VIP}/" in out:
            owners.append(node)
    return owners


def vip_serves():
    """True when the VIP answers HTTP (i.e. a Stalwart node holds it)."""
    try:
        status, _ = http("GET", f"http://{VIP}:8080/healthz/live", timeout=3)
        return status == 200
    except Exception:  # noqa: BLE001
        return False


def converged(expect_leader=None):
    """Exactly one node reports leader, it matches rqlite and owns the VIP."""
    leader = rqlite_leader()
    if leader is None or (expect_leader is not None and leader != expect_leader):
        return False
    roles = reported_roles()
    if [n for n, r in roles.items() if r] != [leader]:
        return False
    if vip_owners() != [leader]:
        return False
    return leader


def blip(node, seconds):
    """Drop all of node's eth0 traffic for exactly `seconds` (one exec, so
    docker exec latency does not stretch the outage)."""
    compose("exec", "-T", f"net{node}", "sh", "-c",
            "iptables -I INPUT -i eth0 -j DROP && iptables -I OUTPUT -o eth0 -j DROP; "
            f"sleep {seconds}; "
            "iptables -D INPUT -i eth0 -j DROP; iptables -D OUTPUT -o eth0 -j DROP")


def isolate(node, on=True):
    op = "-I" if on else "-D"
    compose("exec", "-T", f"net{node}", "sh", "-c",
            f"iptables {op} INPUT -i eth0 -j DROP; iptables {op} OUTPUT -o eth0 -j DROP")


def iptables(node, *rules):
    for rule in rules:
        compose("exec", "-T", f"net{node}", "iptables", *rule.split())


# ------------------------------------------------------------------- mail ops


def make_mail(sender, recipient, subject, node):
    msg = EmailMessage()
    msg["From"] = f"{sender}@{DOMAIN}"
    msg["To"] = f"{recipient}@{DOMAIN}"
    msg["Subject"] = subject
    msg["Message-ID"] = f"<{uuid.uuid4()}@{DOMAIN}>"
    msg.set_content(f"Test message {subject} via node{node}\n")
    return msg


def send_mail(node, sender, recipient, subject):
    with smtplib.SMTP_SSL(NODES[node], 465, context=TLS, timeout=30) as smtp:
        smtp.login(f"{sender}@{DOMAIN}", USERS[sender])
        smtp.send_message(make_mail(sender, recipient, subject, node))


def send_batch(node, sender, recipient, subjects, delay=0.0):
    """Several messages over one SMTP session (stays under the default
    inbound throttle of 5 new connections/s per IP, which is cluster-wide)."""
    time.sleep(delay)
    with smtplib.SMTP_SSL(NODES[node], 465, context=TLS, timeout=60) as smtp:
        smtp.login(f"{sender}@{DOMAIN}", USERS[sender])
        for subject in subjects:
            smtp.send_message(make_mail(sender, recipient, subject, node))


def jmap_subjects(node, user):
    auth = (f"{user}@{DOMAIN}", USERS[user])
    _, session = http("GET", f"http://{NODES[node]}:8080/jmap/session", auth=auth)
    account = session["primaryAccounts"]["urn:ietf:params:jmap:mail"]
    q, g = jmap(
        node,
        auth,
        [
            ("Email/query", {"accountId": account, "limit": 1000}),
            ("Email/get", {"accountId": account, "#ids": {"resultOf": "0", "name": "Email/query", "path": "/ids"},
                           "properties": ["subject"]}),
        ],
    )
    return [e["subject"] for e in g["list"]]


def imap_uids(node, user):
    with imaplib.IMAP4_SSL(NODES[node], 993, ssl_context=TLS, timeout=30) as imap:
        imap.login(f"{user}@{DOMAIN}", USERS[user])
        imap.select("INBOX", readonly=True)
        _, data = imap.uid("SEARCH", None, "ALL")
        return [int(x) for x in data[0].split()]


# ------------------------------------------------------------------ bootstrap


def bootstrap():
    os.makedirs(os.path.join(HERE, "state"), exist_ok=True)
    for node in NODES:
        os.makedirs(os.path.join(HERE, "state", f"node{node}"), exist_ok=True)
        os.makedirs(os.path.join(HERE, "state", f"sidecar{node}"), exist_ok=True)

    log("starting valkey, rqlite and sidecars")
    compose("up", "-d", "valkey", "net1", "net2", "net3", "rqlite1", "rqlite2", "rqlite3",
            "sidecar1", "sidecar2", "sidecar3")
    leader = wait_until(rqlite_leader, 60, what="rqlite leader election")
    log(f"rqlite cluster up, leader is node{leader}")

    config = os.path.join(HERE, "state", "node1", "config.json")
    if not os.path.exists(config):
        log("starting stalwart1 in bootstrap mode")
        compose("up", "-d", "stalwart1")
        wait_until(lambda: healthy(1), 60, what="stalwart1 (bootstrap mode)")
        [got] = jmap(1, ADMIN, [("x:Bootstrap/get", {"ids": None})])
        boot_id = got["list"][0]["id"]
        data_store = {
            "@type": "Rqlite",
            "urls": {url: True for url in RQLITE_URLS},
            "readConsistency": "weak",
            "leaderNotifyUrl": "http://127.0.0.1:9000/leader",
            "pollInterval": int(POLL * 1000),
            "leaderDebounce": int(DEBOUNCE * 1000),
            "leaderResendInterval": 30000,
        }
        [res] = jmap(1, ADMIN, [("x:Bootstrap/set", {"update": {boot_id: {
            "defaultHostname": "node1.example.com",
            "defaultDomain": DOMAIN,
            "requestTlsCertificate": False,
            "generateDkimKeys": False,
            "dataStore": data_store,
            "inMemoryStore": {"@type": "Redis", "url": REDIS},
            "tracer": {"@type": "Stdout", "enable": True, "level": "info", "ansi": False},
        }}})])
        jmap_set_ok(res, "bootstrap")
        log(f"bootstrap done: {json.dumps(res.get('updated'))}")
        wait_until(lambda: os.path.exists(config), 30, what="config.json")
        compose("restart", "stalwart1")
    else:
        compose("up", "-d", "stalwart1")
    wait_until(lambda: healthy(1), 120, what="stalwart1")

    # Cluster coordinator (pub/sub between nodes). "Default" uses the
    # in-memory store, which is Redis/Valkey here.
    [cur] = jmap(1, ADMIN, [("x:Coordinator/get", {"ids": ["singleton"]})])
    coord = cur["list"][0] if cur["list"] else {}
    if coord.get("@type") != "Default":
        [res] = jmap(1, ADMIN, [("x:Coordinator/set", {"update": {coord.get("id", "singleton"): {
            "@type": "Default"}}})])
        jmap_set_ok(res, "coordinator")
        log("coordinator set to Default (Redis), restarting stalwart1")
        compose("restart", "stalwart1")
        wait_until(lambda: healthy(1), 120, what="stalwart1 after coordinator change")

    # Test users
    [doms] = jmap(1, ADMIN, [("x:Domain/query", {})])
    domain_id = doms["ids"][0]
    [accts] = jmap(1, ADMIN, [("x:Account/query", {})])
    [existing] = jmap(1, ADMIN, [("x:Account/get", {"ids": accts["ids"], "properties": ["name"]})])
    names = {a.get("name") for a in existing["list"]}
    create = {
        user: {"@type": "User", "name": user, "domainId": domain_id,
               "credentials": {"0": {"@type": "Password", "secret": secret}}}
        for user, secret in USERS.items() if user not in names
    }
    if create:
        [res] = jmap(1, ADMIN, [("x:Account/set", {"create": create})])
        jmap_set_ok(res, "accounts")
        log(f"created accounts: {', '.join(create)}")

    # Lab only: the default inbound throttles (5 connections/s per IP and
    # 25 messages/h per sender-domain/recipient, enforced cluster-wide via
    # Redis) would otherwise cap the mail tests.
    [thr] = jmap(1, ADMIN, [("x:MtaInboundThrottle/query", {})])
    [cur] = jmap(1, ADMIN, [("x:MtaInboundThrottle/get", {"ids": thr["ids"], "properties": ["enable"]})])
    enabled = [t["id"] for t in cur["list"] if t.get("enable")]
    if enabled:
        [res] = jmap(1, ADMIN, [("x:MtaInboundThrottle/set", {"update": {i: {"enable": False} for i in enabled}})])
        jmap_set_ok(res, "throttles")
        running = [n for n in NODES if healthy(n)]
        log(f"disabled {len(enabled)} inbound throttles, restarting stalwart{running}")
        compose("restart", *[f"stalwart{n}" for n in running])
        for node in running:
            wait_until(lambda n=node: healthy(n), 120, what=f"stalwart{node} after throttle change")

    # config.json is written by Stalwart (root, mode 0600): copy it via the container
    contents = compose("exec", "-T", "stalwart1", "cat", "/etc/stalwart/config.json")
    log(f"config.json: {contents.strip()}")
    for node in (2, 3):
        with open(os.path.join(HERE, "state", f"node{node}", "config.json"), "w") as out:
            out.write(contents)
    log("starting stalwart2 and stalwart3")
    compose("up", "-d", "stalwart2", "stalwart3")
    for node in NODES:
        wait_until(lambda n=node: healthy(n), 120, what=f"stalwart{node}")
    log("all nodes healthy")


# ---------------------------------------------------------------------- tests


def t_initial_leader():
    """Each node reports its own role; exactly one leader; VIP on it."""
    leader = wait_until(converged, DEBOUNCE + 20, what="notifier convergence")
    roles = reported_roles()
    check(all(r is not None for r in roles.values()), f"some node never reported: {roles}")
    check(vip_serves(), "VIP does not answer HTTP")
    return f"leader=node{leader}, roles={roles}, vip on node{leader}"


def t_mail_cross_node():
    """Mail submitted on node1 is readable via JMAP on node2 and node3."""
    subject = f"cross-node {uuid.uuid4().hex[:8]}"
    send_mail(1, "bob", "alice", subject)
    for node in (2, 3):
        wait_until(lambda n=node: subject in jmap_subjects(n, "alice"), 60, what=f"message on node{node}")
    return f"'{subject}' visible on node2 and node3"


def t_concurrent_delivery():
    """6 parallel SMTP sessions (2 per node) x 5 messages: no loss, unique UIDs."""
    before = len(jmap_subjects(1, "alice"))
    tag = uuid.uuid4().hex[:6]
    jobs = [(1 + w % 3, [f"concurrent {tag} {w}-{i}" for i in range(5)], w * 0.3) for w in range(6)]
    with concurrent.futures.ThreadPoolExecutor(6) as pool:
        list(pool.map(lambda j: send_batch(j[0], "bob", "alice", j[1], j[2]), jobs))
    want = {s for _, subjects, _ in jobs for s in subjects}
    wait_until(lambda: want <= set(jmap_subjects(1, "alice")), 120, interval=2, what="all 30 messages")
    detail = []
    for node in NODES:
        subjects = jmap_subjects(node, "alice")
        uids = imap_uids(node, "alice")
        check(len(subjects) == before + 30, f"node{node}: {len(subjects)} messages, expected {before + 30}")
        check(len(uids) == len(set(uids)) == len(subjects), f"node{node}: UIDs not unique/complete: {len(uids)}")
        check(sorted(uids) == list(range(min(uids), min(uids) + len(uids))), f"node{node}: UID gaps")
        detail.append(f"node{node}:{len(subjects)} msgs")
    return ", ".join(detail) + ", UIDs unique and gap-free"


def t_status_blip():
    """Leader's own /status unreachable for 1s (< debounce): no role change sent."""
    leader = wait_until(converged, 30, what="stable cluster")
    marks = event_marks()
    rule = "-p tcp -d 127.0.0.1 --dport 4001 -j DROP"
    compose("exec", "-T", f"net{leader}", "sh", "-c",
            f"iptables -I OUTPUT {rule}; sleep 1; iptables -D OUTPUT {rule}")
    time.sleep(DEBOUNCE + 3)
    changes = {n: transitions(n, marks[n]) for n in NODES}
    check(not any(changes.values()), f"role changes sent during blip: {changes}")
    check(converged(leader) == leader, "cluster not converged on the same leader after blip")
    return f"node{leader} kept leadership, 0 notifications"


def t_network_blip():
    """Leader's whole network down for 1s: final state consistent, no flapping."""
    leader = wait_until(converged, 30, what="stable cluster")
    marks = event_marks()
    blip(leader, 1)
    new_leader = wait_until(converged, DEBOUNCE + 20, what="convergence after blip")
    flaps = []
    for node in NODES:
        evs = transitions(node, marks[node])
        # A node must not report a role and then the opposite role within the debounce
        for a, b in zip(evs, evs[1:]):
            if b["received"] - a["received"] < DEBOUNCE:
                flaps.append((node, a["isLeader"], b["isLeader"]))
    check(not flaps, f"flapping notifications: {flaps}")
    sent = sum(len(transitions(n, marks[n])) for n in NODES)
    moved = "unchanged" if new_leader == leader else f"moved node{leader}->node{new_leader}"
    return f"leadership {moved}, {sent} role-change notifications"


def t_leader_partition():
    """Leader isolated for 12s: new leader notified, old leader steps down, rejoin OK."""
    leader = wait_until(converged, 30, what="stable cluster")
    marks = event_marks()
    isolate(leader)
    t0 = time.time()
    try:
        def new_leader_reported():
            for node in NODES:
                if node != leader and any(e["isLeader"] for e in transitions(node, marks[node])):
                    return node
            return None
        new = wait_until(new_leader_reported, 30, what="new leader notification")
        t_new = time.time() - t0

        def old_stepped_down():
            return any(not e["isLeader"] for e in transitions(leader, marks[leader]))
        wait_until(old_stepped_down, 30, what=f"node{leader} reporting not-leader")
        t_old = time.time() - t0
        time.sleep(max(0, 12 - (time.time() - t0)))
    finally:
        isolate(leader, False)
    final = wait_until(converged, DEBOUNCE + 30, what="convergence after heal")
    wait_until(lambda: rqlite_status(leader)["store"]["raft"]["state"] == "Follower", 30,
               what=f"node{leader} rejoining as follower")
    subject = f"after-partition {uuid.uuid4().hex[:8]}"
    send_mail(leader, "bob", "alice", subject)
    wait_until(lambda: subject in jmap_subjects(final, "alice"), 60, what="mail via healed node")
    return (f"node{leader}->node{new}: new leader notified after {t_new:.1f}s, "
            f"old leader stepped down after {t_old:.1f}s; healed node delivers mail")


def t_rqlited_down():
    """rqlited stopped on the leader node: its Stalwart fails over to peers."""
    leader = wait_until(converged, 30, what="stable cluster")
    marks = event_marks()
    t0 = time.time()
    compose("stop", "-t", "2", f"rqlite{leader}")
    try:
        wait_until(lambda: any(not e["isLeader"] for e in transitions(leader, marks[leader])), 30,
                   what=f"node{leader} reporting not-leader")
        t_down = time.time() - t0
        new = wait_until(lambda: next((n for n in NODES if n != leader and reported_roles()[n]), None), 30,
                         what="new leader notification")
        err = events(leader)[-1].get("error")
        check(err, "not-leader report should carry the status error")
        subject = f"rqlited-down {uuid.uuid4().hex[:8]}"
        send_mail(leader, "bob", "alice", subject)
        wait_until(lambda: subject in jmap_subjects(leader, "alice"), 60,
                   what=f"mail via node{leader} without local rqlited")
    finally:
        compose("start", f"rqlite{leader}")
    wait_until(lambda: (rqlite_status(leader) or {}).get("store", {}).get("raft", {}).get("state") == "Follower",
               60, what=f"rqlite{leader} rejoining")
    final = wait_until(converged, DEBOUNCE + 30, what="convergence after restart")
    return (f"node{leader} reported not-leader after {t_down:.1f}s (error: {err[:60]}), "
            f"node{new} took over; node{leader} still served mail via peers; final leader node{final}")


def t_resend():
    """Every node re-sends its current role periodically (resend interval 30s)."""
    marks = event_marks()
    time.sleep(33)
    got = new_events(marks)
    missing = [n for n, evs in got.items() if not any(e.get("reason") == "resend" for e in evs)]
    check(not missing, f"no resend from nodes {missing}")
    return "resend received from all nodes"


def t_blip_keeps_leader():
    """Leader's network down for BLIPS seconds (default 1,2,1,2): leader and VIP must
    not move. Only expected to pass with raised rqlite raft timeouts (RQLITE_RAFT_FLAGS)."""
    out = []
    for seconds in [float(x) for x in os.environ.get("BLIPS", "1,2,1,2").split(",")]:
        leader = wait_until(converged, 60, what="stable cluster")
        marks = event_marks()
        mail_marks = len(jmap_subjects(leader, "alice"))
        blip(leader, seconds)
        time.sleep(DEBOUNCE + 3)
        changes = {n: transitions(n, marks[n]) for n in NODES}
        check(not any(changes.values()), f"{seconds}s blip: role changes sent: {changes}")
        check(converged(leader) == leader, f"{seconds}s blip: leadership moved from node{leader} "
                                           f"to node{rqlite_leader()}")
        # The cluster must still accept writes right after the blip
        subject = f"after-blip {uuid.uuid4().hex[:8]}"
        send_mail(leader, "bob", "alice", subject)
        wait_until(lambda: subject in jmap_subjects(leader, "alice"), 60, what="mail after blip")
        check(len(jmap_subjects(leader, "alice")) == mail_marks + 1, "unexpected message count")
        out.append(f"{seconds:g}s")
    return f"leader stayed on node{leader} through blips of {', '.join(out)}; 0 notifications"


def t_failover_time():
    """Leader node hard-isolated: time until the new leader's sidecar is notified."""
    leader = wait_until(converged, 60, what="stable cluster")
    marks = event_marks()
    isolate(leader)
    t0 = time.time()
    try:
        def new_leader():
            for node in NODES:
                if node != leader and any(e["isLeader"] for e in transitions(node, marks[node])):
                    return node
            return None
        new = wait_until(new_leader, 60, interval=0.2, what="new leader notification")
        took = time.time() - t0
    finally:
        isolate(leader, False)
    wait_until(converged, DEBOUNCE + 60, what="convergence after heal")
    return f"node{leader}->node{new}: sidecar notified {took:.1f}s after isolation"


# Not part of the default run (they depend on how rqlite is tuned).
EXTRA_TESTS = [
    ("blip_keeps_leader", t_blip_keeps_leader),
    ("failover_time", t_failover_time),
]

TESTS = [
    ("initial_leader", t_initial_leader),
    ("mail_cross_node", t_mail_cross_node),
    ("concurrent_delivery", t_concurrent_delivery),
    ("status_blip", t_status_blip),
    ("network_blip", t_network_blip),
    ("leader_partition", t_leader_partition),
    ("rqlited_down", t_rqlited_down),
    ("resend", t_resend),
]


def run_tests(names):
    if names:
        selected = [(n, f) for n, f in TESTS + EXTRA_TESTS if n in names]
    else:
        selected = TESTS
    results = []
    for name, fn in selected:
        log(f"=== {name}: {fn.__doc__}")
        start = time.time()
        try:
            detail = fn()
            results.append((name, "PASS", detail, time.time() - start))
            log(f"PASS {name}: {detail}")
        except Exception as err:  # noqa: BLE001
            results.append((name, "FAIL", str(err), time.time() - start))
            log(f"FAIL {name}: {err}")
    print("\nSUMMARY")
    for name, status, detail, took in results:
        print(f"  {status:4} {name:20} {took:5.1f}s  {detail}")
    with open(os.path.join(HERE, "state", "results.json"), "w") as fh:
        json.dump([dict(zip(("name", "status", "detail", "seconds"), r)) for r in results], fh, indent=2)
    return 0 if all(r[1] == "PASS" for r in results) else 1


def main(argv):
    if not argv or argv[0] not in ("bootstrap", "test"):
        print(__doc__)
        return 2
    if argv[0] == "bootstrap":
        bootstrap()
        return 0
    return run_tests(argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
