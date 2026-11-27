#!/usr/bin/env python3
"""
TCP congestion-control lab: CUBIC vs BBR (falls back to Reno if BBR is missing), on Mininet.

START IT WITH (inside the lab VM, from the folder this file is in):

    sudo python3 tcp_cc_lab.py

Other options:
    sudo python3 tcp_cc_lab.py --quick               # ~3 min smoke test (5 s runs, 1 run each)
    sudo python3 tcp_cc_lab.py --screenshots pause   # always pause for manual screenshots
    sudo python3 tcp_cc_lab.py --formula "EXPR"      # give the class formula up front
    python3 tcp_cc_lab.py --replot results_YYYYmmdd_HHMMSS   # redo plots / new formula, no sudo, no re-run

Topology:   h1 (10.0.0.1) --- s1 --- h2 (10.0.0.2)        traffic h1 -> h2
Bottleneck: s1-eth2 (s1 -> h2) via netem:  rate 20mbit  delay 100ms  limit <queue> packets  loss <p>%

Experiment:
  1. Lab check (tools, kernel congestion-control modules, topology, link config, ping)
  2. Loss sweep: CUBIC and BBR/Reno, 3 x 30 s runs each at 0, 0.1, 0.5, 1, 2 % loss, 1000-packet queue
  3. Fairness: both algorithms together for 60 s at 0 % loss, queue 1000 then 250, Jain's index
  4. Summary table, CSVs, plots (optionally with your class formula overlaid)

Everything (commands, real output, errors, screenshots) goes into results_<timestamp>/.
"""
import argparse
import contextlib
import csv
import datetime
import json
import math
import os
import re
import signal
import subprocess
import sys
import time
import traceback

# ----------------------------------------------------------------------------- settings
H1_IP, H2_IP = "10.0.0.1", "10.0.0.2"
BOTTLENECK = "s1-eth2"
RATE_MBIT = 20
DELAY_MS = 100
SWEEP_QUEUE = 1000
LOSSES = [0, 0.1, 0.5, 1, 2]           # percent
FAIR_QUEUES = [1000, 250]               # packets
BASE_PORT = 5201
SS_LOOP = ('while true; do echo "### $(date +%s.%N)"; '
           'ss -tin dst ' + H2_IP + '; sleep 1; done')

# Where the script pauses (or auto-captures) screenshots. Edit freely.
SHOT_TEXT = {
    "01_lab_check":        "Lab check table + link config (tc qdisc) + ping result",
    "02_loss_sweep_summary": "Loss-sweep summary table",
    "03_fairness_q1000":   "Fairness result, 1000-packet queue",
    "04_fairness_q250":    "Fairness result, 250-packet queue",
    "05_final_summary":    "Final summary (and open the plot PNGs if you need them in the report)",
}

ANSI = re.compile(r"\x1b\[[0-9;]*m")
COLOR = sys.stdout.isatty()


def col(s, code):
    return f"\033[{code}m{s}\033[0m" if COLOR else s


def red(s): return col(s, "1;31")
def grn(s): return col(s, "1;32")
def yel(s): return col(s, "1;33")
def cyn(s): return col(s, "1;36")
def dim(s): return col(s, "2")


def now():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def banner(title):
    line = "=" * 78
    print("\n" + cyn(line) + "\n" + cyn("  " + title) + "\n" + cyn(line), flush=True)


class Tee:
    """Mirror everything printed to console.log (without colour codes)."""
    def __init__(self, stream, path):
        self.stream, self.f = stream, open(path, "a", buffering=1)

    def write(self, s):
        self.stream.write(s)
        self.f.write(ANSI.sub("", s))

    def flush(self):
        self.stream.flush()
        self.f.flush()

    def isatty(self):
        return self.stream.isatty()


class CmdError(RuntimeError):
    pass


class FatalError(RuntimeError):
    pass


# ----------------------------------------------------------------------------- command runner + logging
class Lab:
    def __init__(self, out):
        self.out = out
        self.cmdlog = open(os.path.join(out, "commands.log"), "a", buffering=1)
        self.errlog = os.path.join(out, "errors.log")
        self.errors = []
        self.step_name = "startup"
        self.last_cmd = None

    def rel(self, p):
        return os.path.relpath(p, self.out)

    def note(self, text):
        """Record a non-shell action (e.g. a Mininet Python API call) in commands.log."""
        self.cmdlog.write(f"\n[{now()}] [{self.step_name}] # {text}\n")

    def _hdr(self, where, cmd, echo=True):
        self.last_cmd = f"{where}$ {cmd}"
        self.cmdlog.write(f"\n[{now()}] [{self.step_name}] {where}$ {cmd}\n")
        if echo:
            print(dim(f"    {where}$ {cmd}"), flush=True)

    @staticmethod
    def _popen(cmd, host, **kw):
        argv = ["bash", "-c", cmd]
        if host is not None:
            return host.popen(argv, **kw)          # runs inside the Mininet host's namespace
        return subprocess.Popen(argv, **kw)

    def run(self, cmd, host=None, save=None, append=False, check=False, timeout=120,
            show=False, echo=True):
        where = host.name if host is not None else "root"
        self._hdr(where, cmd, echo)
        t0 = time.time()
        p = self._popen(cmd, host, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        timed_out = False
        try:
            raw, _ = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            _kill(p)
            raw, _ = p.communicate()
        out = (raw or b"").decode(errors="replace")
        rc = "timeout" if timed_out else p.returncode
        self.cmdlog.write(out if out.endswith("\n") or not out else out + "\n")
        self.cmdlog.write(f"[exit {rc}, {time.time() - t0:.1f}s]\n")
        if save:
            with open(save, "a" if append else "w") as f:
                f.write(f"[{now()}] {where}$ {cmd}\n{out}[exit {rc}]\n\n")
        if show:
            for line in out.rstrip().splitlines():
                print("      " + line)
        if check and rc != 0:
            raise CmdError(f"command failed (exit {rc}) on {where}: {cmd}\n{out[-1500:]}")
        return rc, out

    def spawn(self, cmd, host, outpath, errpath=None):
        """Start a background command; stdout (and stderr) go straight to files."""
        where = host.name if host is not None else "root"
        self._hdr(where, f"{cmd}   &   (output -> {self.rel(outpath)})")
        fo = open(outpath, "wb")
        fe = open(errpath, "wb") if errpath else None
        kw = {} if host is not None else {"start_new_session": True}
        p = self._popen(cmd, host, stdout=fo, stderr=fe if fe else subprocess.STDOUT, **kw)
        p._files, p._cmd, p._where, p._out = [fo] + ([fe] if fe else []), cmd, where, outpath
        return p

    def reap(self, p, timeout=10, stop=False):
        if stop and p.poll() is None:
            _kill(p, signal.SIGTERM)
        try:
            p.wait(timeout=timeout)
            status = p.returncode
        except subprocess.TimeoutExpired:
            _kill(p)
            p.wait()
            status = f"killed after {timeout}s timeout"
        for f in p._files:
            f.close()
        self.cmdlog.write(f"[{now()}] {p._where}: background `{p._cmd}` ended "
                          f"(exit {status}); output in {self.rel(p._out)}\n")
        return status

    @contextlib.contextmanager
    def step(self, name, fatal=False):
        prev, self.step_name = self.step_name, name
        try:
            yield
        except (KeyboardInterrupt, FatalError):
            raise
        except Exception as e:
            self.record_error(name, e)
            if fatal:
                raise FatalError(name) from e
        finally:
            self.step_name = prev

    def record_error(self, where, exc):
        n = len(self.errors) + 1
        frames = [f for f in traceback.extract_tb(exc.__traceback__)
                  if os.path.basename(f.filename) == os.path.basename(__file__)]
        loc = f"{os.path.basename(frames[-1].filename)}:{frames[-1].lineno} in {frames[-1].name}()" \
            if frames else "?"
        with open(self.errlog, "a") as f:
            f.write(f"\n===== ERROR #{n}  {now()} =====\n"
                    f"Step:          {where}\nScript line:   {loc}\nLast command:  {self.last_cmd}\n\n")
            f.write("".join(traceback.format_exception(type(exc), exc, exc.__traceback__)))
        self.cmdlog.write(f"!!! ERROR #{n} in step '{where}': {exc}\n")
        first = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
        self.errors.append({"n": n, "step": where, "reason": first, "cmd": self.last_cmd, "loc": loc})
        print(red(f"\n  ✖ FAILED (error #{n}) in step: {where}"))
        print(red(f"    reason:       {first}"))
        print(red(f"    last command: {self.last_cmd}"))
        print(red(f"    script line:  {loc}"))
        print(red(f"    full details: {self.rel(self.errlog)} (error #{n})\n"), flush=True)


def _kill(p, sig=signal.SIGKILL):
    try:
        os.killpg(p.pid, sig)      # mnexec -d / start_new_session => own process group
    except Exception:
        try:
            p.send_signal(sig)
        except Exception:
            pass


# ----------------------------------------------------------------------------- screenshots
class Shots:
    def __init__(self, lab, mode):
        self.lab, self.mode, self.tool = lab, mode, None
        self.dir = os.path.join(lab.out, "screenshots")
        os.makedirs(self.dir, exist_ok=True)
        self.taken, self.manual = [], []
        if mode == "auto":
            self._detect()

    def _env(self):
        env = dict(os.environ)
        if not env.get("XAUTHORITY") and os.environ.get("SUDO_USER"):
            xa = os.path.expanduser(f"~{os.environ['SUDO_USER']}/.Xauthority")
            if os.path.exists(xa):
                env["XAUTHORITY"] = xa
        return env

    def _detect(self):
        if not os.environ.get("DISPLAY"):
            print(yel("  Screenshots: no graphical DISPLAY -> I will PAUSE so you can take them yourself."))
            return
        cands = [["scrot", "-o", "{f}"], ["import", "-window", "root", "{f}"],
                 ["gnome-screenshot", "-f", "{f}"], ["xfce4-screenshooter", "-f", "-s", "{f}"]]
        test = os.path.join(self.dir, ".test.png")
        for c in cands:
            try:
                argv = [a.replace("{f}", test) for a in c]
                r = subprocess.run(argv, env=self._env(), stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL, timeout=15)
                if r.returncode == 0 and os.path.exists(test) and os.path.getsize(test) > 0:
                    os.remove(test)
                    self.tool = c
                    print(grn(f"  Screenshots: automatic, using `{c[0]}` -> {self.lab.rel(self.dir)}/"))
                    return
            except Exception:
                continue
        print(yel("  Screenshots: no working screenshot tool -> I will PAUSE so you can take them yourself."))

    def take(self, key, blocking=True):
        text = SHOT_TEXT.get(key, key)
        path = os.path.join(self.dir, key + ".png")
        if self.tool:
            argv = [a.replace("{f}", path) for a in self.tool]
            self.lab.note("screenshot: " + " ".join(argv))
            try:
                r = subprocess.run(argv, env=self._env(), stdout=subprocess.DEVNULL,
                                   stderr=subprocess.PIPE, timeout=20)
                if r.returncode == 0 and os.path.exists(path):
                    self.taken.append(path)
                    print(grn(f"  📸 saved screenshot {self.lab.rel(path)}  ({text})"), flush=True)
                    return
                raise RuntimeError(r.stderr.decode(errors="replace").strip() or "screenshot failed")
            except Exception as e:
                print(yel(f"  📸 automatic screenshot failed ({e}); falling back to manual."))
        if not blocking:
            print(yel(f"  📸 Good moment for a screenshot if you want one: {text}"), flush=True)
            return
        self.manual.append(f"{key}.png  — {text}")
        if self.mode == "off" or not sys.stdin.isatty():
            print(yel(f"  📸 SCREENSHOT POINT (not pausing): {text}  -> suggested name {key}.png"))
            return
        print(yel(f"\n  📸 SCREENSHOT: {text}"))
        print(yel(f"     Suggested file name: {key}.png  (put it in {self.lab.rel(self.dir)}/)"))
        try:
            input(yel("     Take it now, then press Enter to continue... "))
        except EOFError:
            pass


# ----------------------------------------------------------------------------- parsing helpers
def parse_ping(text):
    m = re.search(r"= ([\d.]+)/([\d.]+)/([\d.]+)/([\d.]+) ms", text)
    loss = re.search(r"([\d.]+)% packet loss", text)
    return {"min": float(m.group(1)) if m else None, "avg": float(m.group(2)) if m else None,
            "max": float(m.group(3)) if m else None, "loss": float(loss.group(1)) if loss else None}


def tc_counts(text):
    m = re.search(r"Sent (\d+) bytes (\d+) pkt \(dropped (\d+), overlimits (\d+) requeues (\d+)\)", text)
    if not m:
        return None
    return {"bytes": int(m.group(1)), "pkts": int(m.group(2)), "dropped": int(m.group(3))}


def ss_latest(path, nflows):
    """Most recent ss -ti sample: the nflows data connections (largest bytes_acked)."""
    try:
        with open(path, errors="replace") as f:
            blocks = f.read().split("### ")
    except OSError:
        return []
    for blk in reversed(blocks):
        flows = []
        for line in blk.splitlines():
            if "cwnd:" not in line:
                continue
            g = lambda rx: (re.search(rx, line).group(1) if re.search(rx, line) else None)
            flows.append({"alg": g(r"\b(cubic|bbr2?|reno|htcp|vegas|westwood)\b") or "?",
                          "cwnd": g(r"\bcwnd:(\d+)"), "rtt": g(r"\brtt:([\d.]+)"),
                          "rate": g(r"delivery_rate ([\d.]+\w+)"),
                          "acked": int(g(r"bytes_acked:(\d+)") or 0)})
        if flows:
            return sorted(flows, key=lambda x: -x["acked"])[:nflows]
    return []


def ss_algs(path):
    try:
        with open(path, errors="replace") as f:
            txt = f.read()
    except OSError:
        return set()
    return set(re.findall(r"^\s+.*?\b(cubic|bbr2?|reno)\b.*cwnd:", txt, re.M))


def parse_iperf(path):
    with open(path, errors="replace") as f:
        txt = f.read()
    if not txt.strip():
        raise RuntimeError(f"iperf3 produced no output ({os.path.basename(path)})")
    j = json.loads(txt)
    if j.get("error"):
        raise RuntimeError("iperf3 error: " + j["error"])
    end = j["end"]
    snd = end["streams"][0]["sender"]
    ms = lambda k: (snd[k] / 1000.0) if k in snd else float("nan")
    return {
        "mbps": end["sum_received"]["bits_per_second"] / 1e6,
        "sender_mbps": end["sum_sent"]["bits_per_second"] / 1e6,
        "retrans": end["sum_sent"].get("retransmits"),
        "rtt_mean": ms("mean_rtt"), "rtt_min": ms("min_rtt"), "rtt_max": ms("max_rtt"),
        "cc": end.get("sender_tcp_congestion", ""),
        "mss": j.get("start", {}).get("tcp_mss_default"),
        "series": [(iv["sum"]["end"], iv["sum"]["bits_per_second"] / 1e6)
                   for iv in j.get("intervals", [])],
    }


def jain(xs):
    xs = [x for x in xs if x is not None]
    return (sum(xs) ** 2) / (len(xs) * sum(x * x for x in xs)) if xs and any(xs) else float("nan")


def fmt(x, nd=2):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "—"
    return f"{x:.{nd}f}"


# ----------------------------------------------------------------------------- lab steps
def lab_check_tools(lab, d):
    banner("STEP 1/4  LAB CHECK — tools and kernel")
    raw = os.path.join(d, "labcheck_raw.txt")
    rows = []

    def chk(name, cmd, required=True):
        rc, out = lab.run(cmd, save=raw, append=True)
        first = (out.strip().splitlines() or [""])[0][:60]
        rows.append((name, rc == 0, first, required))
        return rc == 0, out

    chk("kernel", "uname -r")
    chk("Mininet", "mn --version")
    # Without ovs-vswitchd, Mininet's switch setup hangs forever, so fail here with a clear message.
    chk("Open vSwitch", "ovs-vsctl --version | head -1 && ovs-vsctl --timeout=10 show >/dev/null && "
        "{ pgrep -x ovs-vswitchd >/dev/null && echo 'ovs-vswitchd running' || "
        "{ echo 'ovs-vswitchd NOT running (start Open vSwitch first)'; exit 1; }; }")
    chk("iperf3", "iperf3 --version | head -1")
    chk("tc (iproute2)", "tc -V")
    chk("ss (iproute2)", "ss -V")
    chk("ping", "command -v ping")
    # Works whether netem is a module or built into the kernel: actually try it in a throwaway namespace.
    chk("netem qdisc", "modprobe sch_netem 2>/dev/null; ip netns del nmcheck 2>/dev/null; "
        "ip netns add nmcheck && ip -n nmcheck link add d0 type dummy && "
        "ip netns exec nmcheck tc qdisc add dev d0 root netem rate 20mbit delay 1ms limit 10 "
        "&& echo netem works; rc=$?; ip netns del nmcheck 2>/dev/null; exit $rc")
    chk("ethtool (offloads)", "ethtool --version", required=False)
    chk("default congestion control", "sysctl -n net.ipv4.tcp_congestion_control", required=False)

    _, avail = chk("available congestion control",
                   "sysctl -n net.ipv4.tcp_available_congestion_control")
    if "cubic" not in avail.split():
        lab.run("modprobe tcp_cubic", save=raw, append=True)
    if "bbr" not in avail.split():
        print(yel("    BBR not loaded — trying modprobe tcp_bbr"))
        lab.run("modprobe tcp_bbr", save=raw, append=True)
    _, avail = lab.run("sysctl -n net.ipv4.tcp_available_congestion_control", save=raw, append=True)
    names = avail.split()
    second = "bbr" if "bbr" in names else "reno"
    rows.append(("CUBIC", "cubic" in names, "available" if "cubic" in names else "missing", True))
    rows.append(("BBR", "bbr" in names,
                 "available" if second == "bbr" else "MISSING -> using Reno instead", False))
    try:
        import matplotlib  # noqa: F401
        rows.append(("matplotlib (plots)", True, matplotlib.__version__, False))
    except Exception:
        rows.append(("matplotlib (plots)", False, "missing: plots skipped (pip3 install matplotlib)", False))

    lines = [f"{'Check':30} {'Result':8} Detail", "-" * 78]
    for name, ok, detail, req in rows:
        res = "PASS" if ok else ("FAIL" if req else "WARN")
        lines.append(f"{name:30} {res:8} {detail}")
    table = "\n".join(lines)
    with open(os.path.join(d, "labcheck.txt"), "w") as f:
        f.write(table + "\n")
    print()
    for line in lines:
        print("  " + (red(line) if " FAIL " in line else yel(line) if " WARN " in line else line))
    missing = [n for n, ok, _, req in rows if req and not ok]
    if missing:
        raise RuntimeError("required item(s) missing: " + ", ".join(missing))
    algs = ["cubic", second]
    print(grn(f"\n  Comparing: {algs[0].upper()} vs {algs[1].upper()}"))
    return algs


def build_net(lab, d):
    banner("Building Mininet topology  h1 --- s1 --- h2")
    from mininet.net import Mininet
    from mininet.link import Link
    from mininet.log import setLogLevel
    try:
        from mininet.node import OVSBridge as Switch
        swkw = {}
    except ImportError:
        from mininet.node import OVSSwitch as Switch
        swkw = {"failMode": "standalone"}
    setLogLevel("warning")
    lab.run("mn -c", save=os.path.join(d, "mn_cleanup.txt"), timeout=180)
    lab.note("Python: net = Mininet(controller=None, switch=%s, link=Link, autoSetMacs=True)" % Switch.__name__)
    net = Mininet(controller=None, switch=Switch, link=Link, autoSetMacs=True, build=False)
    lab.note(f"Python: h1 = net.addHost('h1', ip='{H1_IP}/24'); h2 = net.addHost('h2', ip='{H2_IP}/24')")
    h1 = net.addHost("h1", ip=H1_IP + "/24")
    h2 = net.addHost("h2", ip=H2_IP + "/24")
    lab.note("Python: s1 = net.addSwitch('s1'); net.addLink(h1, s1); net.addLink(h2, s1); net.start()")
    s1 = net.addSwitch("s1", **swkw)
    net.addLink(h1, s1)   # h1-eth0 <-> s1-eth1
    net.addLink(h2, s1)   # h2-eth0 <-> s1-eth2  (bottleneck, egress towards h2)
    net.build()
    net.start()
    print(grn("  Mininet started."))
    return net, h1, h2, s1


def set_link(lab, queue, loss, save):
    lossopt = f" loss {loss:g}%" if loss else ""
    lab.run(f"tc qdisc replace dev {BOTTLENECK} root netem rate {RATE_MBIT}mbit "
            f"delay {DELAY_MS}ms{lossopt} limit {queue}", check=True, save=save, append=True)
    _, out = lab.run(f"tc -s qdisc show dev {BOTTLENECK}", save=save, append=True, show=True)
    low = out.lower()
    problems = []
    if "netem" not in low:
        problems.append("netem not installed")
    if f"limit {queue}" not in low:
        problems.append(f"queue limit {queue} not shown")
    if f"delay {DELAY_MS}" not in low and f"delay {DELAY_MS}.0" not in low:
        problems.append(f"delay {DELAY_MS}ms not shown")
    if f"rate {RATE_MBIT}mbit" not in low:
        problems.append(f"rate {RATE_MBIT}Mbit not shown")
    if loss and "loss" not in low:
        problems.append(f"loss {loss}% not shown")
    if problems:
        raise RuntimeError("bottleneck config check failed: " + "; ".join(problems))


def check_topology(lab, net, h1, h2, s1, d, meta):
    banner("LAB CHECK — topology, bottleneck link and ping")
    save = os.path.join(d, "topology_and_link.txt")
    intf = next((i for i in s1.intfList() if i.name == BOTTLENECK), None)
    if intf is None or intf.link is None:
        raise RuntimeError(f"{BOTTLENECK} does not exist on s1")
    peer = intf.link.intf1 if intf.link.intf2 is intf else intf.link.intf2
    msg = f"{BOTTLENECK} connects to {peer.node.name}:{peer.name}"
    lab.note("check: " + msg)
    print(("  " + grn("PASS ") if peer.node.name == "h2" else "  " + red("FAIL ")) + msg)
    if peer.node.name != "h2":
        raise RuntimeError(f"{BOTTLENECK} should lead to h2, but leads to {peer.node.name}")
    lab.run("ip -br addr", host=h1, save=save, append=True, show=True)
    lab.run("ip -br addr", host=h2, save=save, append=True, show=True)
    lab.run(f"ip -s link show {BOTTLENECK}", save=save, append=True)
    # Offloads off so netem's packet limit counts real 1500-byte packets, not 64 KB TSO/GSO blobs.
    for host, ifn in [(h1, "h1-eth0"), (h2, "h2-eth0"), (None, "s1-eth1"), (None, BOTTLENECK)]:
        lab.run(f"ethtool -K {ifn} tso off gso off gro off", host=host, save=save, append=True)
    # Don't let cached ssthresh/cwnd from a previous run leak into the next one.
    for host in (h1, h2):
        lab.run("sysctl -w net.ipv4.tcp_no_metrics_save=1", host=host, save=save, append=True)
    rc, out = lab.run(f"ping -c 3 {H2_IP}", host=h1, save=save, append=True, show=True)
    if rc != 0:
        raise RuntimeError("h1 cannot ping h2 (no connectivity)")
    print(cyn(f"\n  Configuring bottleneck {BOTTLENECK}: {RATE_MBIT} Mb/s, {DELAY_MS} ms, "
              f"{SWEEP_QUEUE}-packet queue, 0% loss"))
    set_link(lab, SWEEP_QUEUE, 0, save)
    rc, out = lab.run(f"ping -c 10 {H2_IP}", host=h1, save=os.path.join(d, "ping_baseline.txt"), show=True)
    p = parse_ping(out)
    meta["rtt_base_ms"] = p["avg"]
    if p["avg"] is None:
        raise RuntimeError("ping after shaping failed")
    ok = DELAY_MS * 0.9 <= p["avg"] <= DELAY_MS * 1.5
    print(("  " + grn("PASS ") if ok else "  " + yel("WARN ")) +
          f"baseline RTT {p['avg']:.1f} ms (expected ≈ {DELAY_MS} ms: delay is on one direction only)")


def run_flows(lab, h1, h2, flows, duration, rundir, label, mid_cb=None):
    """flows: list of (alg, port). Runs them simultaneously h1 -> h2. Returns parsed results."""
    os.makedirs(rundir, exist_ok=True)
    _, before = lab.run(f"tc -s qdisc show dev {BOTTLENECK}", save=os.path.join(rundir, "tc_before.txt"))
    servers = [lab.spawn(f"iperf3 -s -1 -p {port}", h2,
                         os.path.join(rundir, f"iperf3_server_{port}.txt")) for _, port in flows]
    time.sleep(1.5)
    ss_path = os.path.join(rundir, "ss_ti.txt")
    ss = lab.spawn(SS_LOOP, h1, ss_path)
    clients = []
    for alg, port in flows:
        tag = f"{alg}_{port}"
        clients.append(lab.spawn(
            f"iperf3 -c {H2_IP} -p {port} -t {duration} -i 1 -C {alg} -J", h1,
            os.path.join(rundir, f"iperf3_{tag}.json"), os.path.join(rundir, f"iperf3_{tag}_stderr.txt")))
    t0, next_print, mid_done = time.time(), 5, False
    try:
        while any(c.poll() is None for c in clients) and time.time() - t0 < duration + 45:
            time.sleep(0.5)
            el = time.time() - t0
            if el >= next_print:
                info = ss_latest(ss_path, len(flows))
                live = "  |  ".join(f"{f['alg']} cwnd={f['cwnd']} rtt={f['rtt']}ms rate={f['rate']}"
                                    for f in info) or "waiting for ss sample"
                print(f"    {label}  t={el:3.0f}/{duration}s   {live}", flush=True)
                next_print += 5
            if mid_cb and not mid_done and el >= duration / 2:
                mid_cb()
                mid_done = True
    finally:
        cstat = [lab.reap(c, timeout=max(5, duration + 45 - (time.time() - t0))) for c in clients]
        lab.reap(ss, timeout=3, stop=True)
        for s in servers:
            lab.reap(s, timeout=5, stop=True)
    _, after = lab.run(f"tc -s qdisc show dev {BOTTLENECK}", save=os.path.join(rundir, "tc_after.txt"))
    b, a = tc_counts(before), tc_counts(after)
    qd = {"qdisc_pkts": a["pkts"] - b["pkts"], "qdisc_drops": a["dropped"] - b["dropped"]} \
        if a and b and a["pkts"] >= b["pkts"] else {"qdisc_pkts": None, "qdisc_drops": None}
    seen = ss_algs(ss_path)
    results = []
    for (alg, port), st in zip(flows, cstat):
        path = os.path.join(rundir, f"iperf3_{alg}_{port}.json")
        if st != 0:
            err = ""
            try:
                err = open(path.replace(".json", "_stderr.txt")).read().strip()[-300:]
            except OSError:
                pass
            raise RuntimeError(f"iperf3 client {alg}:{port} exited with {st}. {err}")
        r = parse_iperf(path)
        r.update(qd)
        r["json"] = lab.rel(path)
        warn = []
        if r["cc"] and r["cc"] != alg:
            warn.append(f"iperf3 reports {r['cc']}")
        if seen and alg not in seen:
            warn.append(f"ss shows {','.join(sorted(seen))}")
        r["cc_check"] = "ok" if not warn else "MISMATCH: " + "; ".join(warn)
        if warn:
            print(yel(f"    ⚠ congestion control check for {alg}: {'; '.join(warn)}"))
        results.append(r)
    return results


# ----------------------------------------------------------------------------- outputs
RUN_FIELDS = ["alg", "loss_pct", "run", "status", "throughput_mbps", "sender_mbps", "retransmits",
              "rtt_mean_ms", "rtt_min_ms", "rtt_max_ms", "qdisc_pkts", "qdisc_drops", "cc_check", "json"]
FAIR_FIELDS = ["queue_pkts", "alg_1", "mbps_1", "alg_2", "mbps_2", "total_mbps", "jain_index",
               "status", "json_1", "json_2"]


def write_csv(path, fields, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})


def read_csv(path):
    def conv(v):
        if v == "":
            return None
        try:
            return float(v)
        except ValueError:
            return v
    with open(path) as f:
        return [{k: conv(v) for k, v in r.items()} for r in csv.DictReader(f)]


def summarize(rows, algs, losses):
    out = []
    for alg in algs:
        for loss in losses:
            all_ = [r for r in rows if r["alg"] == alg and float(r["loss_pct"]) == float(loss)]
            ok = [r for r in all_ if r["status"] == "ok"]
            t = [r["throughput_mbps"] for r in ok]
            rt = [r["retransmits"] for r in ok if r["retransmits"] is not None]
            rtt = [r["rtt_mean_ms"] for r in ok if r["rtt_mean_ms"] is not None
                   and not math.isnan(r["rtt_mean_ms"])]
            out.append({"alg": alg, "loss_pct": loss, "runs_ok": len(ok), "runs": len(all_),
                        "avg_mbps": sum(t) / len(t) if t else None,
                        "min_mbps": min(t) if t else None, "max_mbps": max(t) if t else None,
                        "avg_retransmits": sum(rt) / len(rt) if rt else None,
                        "avg_rtt_ms": sum(rtt) / len(rtt) if rtt else None})
    return out


def summary_text(summ, fair, meta):
    L = []
    L.append(f"Bottleneck {BOTTLENECK}: {RATE_MBIT} Mb/s, {DELAY_MS} ms delay; loss sweep queue "
             f"{SWEEP_QUEUE} pkts; baseline ping RTT {fmt(meta.get('rtt_base_ms'), 1)} ms")
    L.append("")
    L.append("LOSS SWEEP  (throughput = receiver-side iperf3; RTT = sender's mean smoothed RTT)")
    L.append(f"{'Algorithm':10} {'Loss %':>6} {'Runs':>5} {'Avg Mb/s':>9} {'Min–Max Mb/s':>15} "
             f"{'Avg retrans':>12} {'Avg RTT ms':>11}")
    L.append("-" * 74)
    for s in summ:
        mm = f"{fmt(s['min_mbps'])}–{fmt(s['max_mbps'])}" if s["avg_mbps"] is not None else "—"
        L.append(f"{s['alg'].upper():10} {s['loss_pct']:>6g} {s['runs_ok']:>2.0f}/{s['runs']:<2.0f} "
                 f"{fmt(s['avg_mbps']):>9} {mm:>15} {fmt(s['avg_retransmits'], 0):>12} "
                 f"{fmt(s['avg_rtt_ms'], 1):>11}")
    if fair:
        L.append("")
        L.append("FAIRNESS  (both flows together, 0% loss; Jain J = (x1+x2)^2 / (2*(x1^2+x2^2)), 1 = perfectly fair)")
        L.append(f"{'Queue':>6}  {'Flow 1':>18}  {'Flow 2':>18}  {'Total':>8}  {'Jain J':>7}")
        L.append("-" * 66)
        for f in fair:
            if f["status"] != "ok":
                L.append(f"{f['queue_pkts']:>6.0f}  FAILED — see errors.log")
                continue
            L.append(f"{f['queue_pkts']:>6.0f}  {f['alg_1'].upper():>6} {fmt(f['mbps_1']):>7} Mb/s  "
                     f"{f['alg_2'].upper():>6} {fmt(f['mbps_2']):>7} Mb/s  {fmt(f['total_mbps']):>8}  "
                     f"{fmt(f['jain_index'], 3):>7}")
    return "\n".join(L)


# ----------------------------------------------------------------------------- formula + plots
SAFE = {k: getattr(math, k) for k in ("sqrt", "log", "log10", "log2", "exp", "pi", "e", "pow", "floor", "ceil")}
SAFE.update(min=min, max=max, abs=abs)
UNITS = {"mbps": 1.0, "bps": 1e-6, "Bps": 8e-6}


def formula_vars(meta, p):
    rtt_ms = meta.get("rtt_base_ms") or DELAY_MS
    return {"p": p, "loss_pct": p * 100, "rtt": rtt_ms / 1000.0, "rtt_ms": rtt_ms,
            "mss": meta.get("mss") or 1448, "link": float(RATE_MBIT)}


def eval_formula(expr, meta, p):
    return float(eval(expr, {"__builtins__": {}}, {**SAFE, **formula_vars(meta, p)}))


def ask_formula(args, meta, out):
    expr, units = args.formula, args.formula_units
    if expr is None:
        if not sys.stdin.isatty():
            return None
        v = formula_vars(meta, 0.01)
        print(cyn("\n  Optional: overlay the throughput formula from class on the plot."))
        print("  Write it as a Python expression. Variables you can use:")
        print(f"    p        loss as a fraction (0.01 = 1%)      loss_pct  loss in percent")
        print(f"    rtt      base RTT in seconds = {v['rtt']:.4f}   rtt_ms    = {v['rtt_ms']:.1f}")
        print(f"    mss      segment size in bytes = {v['mss']:.0f}     link      link rate in Mb/s = {v['link']:g}")
        print("    functions: sqrt log exp pow min max pi   (use ** for powers)")
        print(dim("    syntax example only (not necessarily your class formula):  (mss*8/rtt)*sqrt(3/(2*p))"))
        while True:
            try:
                expr = input("  Formula (press Enter to skip): ").strip()
            except EOFError:
                return None
            if not expr:
                return None
            try:
                val = eval_formula(expr, meta, 0.01)
                print(f"    at p=1% this gives {val:g}")
                break
            except Exception as e:
                print(red(f"    Couldn't evaluate that: {e}. Try again."))
        try:
            u = input("  Units of the result? [1] Mb/s  [2] bits/s  [3] bytes/s   (Enter = Mb/s): ").strip()
        except EOFError:
            u = ""
        units = {"2": "bps", "3": "Bps"}.get(u, "mbps")
    with open(os.path.join(out, "formula.txt"), "w") as f:
        f.write(f"expression: {expr}\nunits: {units}\nvariables used: {formula_vars(meta, 0.01)} (p varies)\n")
    return expr, units


def make_plots(out, rows, fair, meta, formula):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
    algs, losses = meta["algs"], meta["losses"]
    colors = {"cubic": "#1f77b4", "bbr": "#d62728", "reno": "#2ca02c"}
    fig, ax = plt.subplots(figsize=(9, 5.5))
    for i, alg in enumerate(algs):
        c = colors.get(alg, f"C{i}")
        shift = 1 + (0.04 if i else -0.04)
        xs, ys, lo, hi = [], [], [], []
        for loss in losses:
            v = [r["throughput_mbps"] for r in rows if r["alg"] == alg and float(r["loss_pct"]) == loss
                 and r["status"] == "ok"]
            if not v:
                continue
            x = loss * shift
            ax.scatter([x] * len(v), v, color=c, alpha=0.3, s=14, zorder=2)
            xs.append(x); ys.append(sum(v) / len(v)); lo.append(min(v)); hi.append(max(v))
        if xs:
            ys, lo, hi = np.array(ys), np.array(lo), np.array(hi)
            ax.errorbar(xs, ys, yerr=[ys - lo, hi - ys], color=c, marker="o", capsize=4, lw=2, zorder=3,
                        label=f"{alg.upper()}  mean (bars = min–max, dots = runs)")
    ax.axhline(RATE_MBIT, ls=":", color="gray", label=f"link rate {RATE_MBIT} Mb/s")
    if formula:
        expr, units = formula
        ps = np.geomspace(0.01, max(losses) * 1.15, 300)
        ysf = []
        for pp in ps:
            try:
                ysf.append(eval_formula(expr, meta, pp / 100.0) * UNITS[units])
            except Exception:
                ysf.append(np.nan)
        ax.plot(ps, ysf, "k--", lw=1.5, label=f"class formula: {expr}")
    ax.set_xscale("symlog", linthresh=0.1, linscale=0.6)
    ax.set_xticks(losses)
    ax.set_xticklabels([f"{l:g}" for l in losses])
    ax.set_xlim(-0.01, max(losses) * 1.3)
    ax.set_ylim(0, RATE_MBIT * 1.2)
    ax.set_xlabel("Packet loss on bottleneck (%)")
    ax.set_ylabel("Throughput (Mb/s)")
    ax.set_title(f"Throughput vs loss — {RATE_MBIT} Mb/s, {DELAY_MS} ms, {SWEEP_QUEUE}-pkt queue")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8, loc="upper right")
    fig.tight_layout()
    p1 = os.path.join(out, "throughput_vs_loss.png")
    fig.savefig(p1, dpi=150)
    plt.close(fig)
    made = [p1]

    good = [f for f in fair if f["status"] == "ok"]
    if good:
        fig, axes = plt.subplots(1, len(good), figsize=(6 * len(good), 4.5), squeeze=False)
        for ax, f in zip(axes[0], good):
            for k in (1, 2):
                try:
                    s = parse_iperf(os.path.join(out, f[f"json_{k}"]))["series"]
                except Exception:
                    continue
                alg = f[f"alg_{k}"]
                ax.plot([t for t, _ in s], [v for _, v in s], color=colors.get(alg, f"C{k}"),
                        label=f"{alg.upper()} avg {f[f'mbps_{k}']:.2f} Mb/s")
            ax.axhline(RATE_MBIT, ls=":", color="gray")
            ax.set_title(f"Queue {f['queue_pkts']:.0f} pkts — Jain J = {f['jain_index']:.3f}")
            ax.set_xlabel("Time (s)")
            ax.set_ylabel("Throughput per second (Mb/s)")
            ax.set_ylim(0, RATE_MBIT * 1.2)
            ax.grid(alpha=0.3)
            ax.legend(fontsize=8)
        fig.tight_layout()
        p2 = os.path.join(out, "fairness_timeseries.png")
        fig.savefig(p2, dpi=150)
        plt.close(fig)
        made.append(p2)
    return made


def finish_outputs(lab, out, rows, fair, meta, args):
    banner("STEP 4/4  SUMMARY, CSV FILES AND PLOTS")
    with lab.step("write summary"):
        summ = summarize(rows, meta["algs"], meta["losses"])
        write_csv(os.path.join(out, "summary.csv"), list(summ[0].keys()) if summ else ["alg"], summ)
        text = summary_text(summ, fair, meta)
        with open(os.path.join(out, "summary.txt"), "w") as f:
            f.write(text + "\n")
        print("\n" + text + "\n")
    if not any(r["status"] == "ok" for r in rows) and not fair:
        print(yel("  No successful runs, so no plot."))
        return
    with lab.step("make plots"):
        formula = ask_formula(args, meta, out)
        for p in make_plots(out, rows, fair, meta, formula):
            print(grn(f"  plot saved: {lab.rel(p)}"))


# ----------------------------------------------------------------------------- main
def chown_to_user(path):
    uid, gid = os.environ.get("SUDO_UID"), os.environ.get("SUDO_GID")
    if not uid:
        return
    for root, dirs, files in os.walk(path):
        for n in [root] + [os.path.join(root, x) for x in dirs + files]:
            try:
                os.chown(n, int(uid), int(gid))
            except OSError:
                pass


def replot(args):
    out = args.replot
    meta = json.load(open(os.path.join(out, "meta.json")))
    rows = read_csv(os.path.join(out, "runs.csv"))
    fpath = os.path.join(out, "fairness.csv")
    fair = read_csv(fpath) if os.path.exists(fpath) else []
    lab = Lab(out)
    lab.step_name = "replot"
    lab.note(f"replot: {' '.join(sys.argv)}")
    finish_outputs(lab, out, rows, fair, meta, args)


def main():
    ap = argparse.ArgumentParser(description="CUBIC vs BBR/Reno Mininet experiment (run with sudo).")
    ap.add_argument("--runs", type=int, default=3, help="runs per algorithm per loss level (default 3)")
    ap.add_argument("--duration", type=int, default=30, help="seconds per loss-sweep run (default 30)")
    ap.add_argument("--fair-duration", type=int, default=60, help="seconds per fairness run (default 60)")
    ap.add_argument("--quick", action="store_true", help="smoke test: 1 run, 5 s sweep, 10 s fairness")
    ap.add_argument("--screenshots", choices=["auto", "pause", "off"], default="auto",
                    help="auto = capture if possible, else pause; pause = always pause; off = never pause")
    ap.add_argument("--formula", help="class throughput formula (Python expression), skips the prompt")
    ap.add_argument("--formula-units", choices=list(UNITS), default="mbps")
    ap.add_argument("--replot", metavar="RESULTS_DIR", help="only redo summary + plots from a finished run")
    ap.add_argument("--outdir", help="results folder (default results_<timestamp> next to this script)")
    args = ap.parse_args()
    if args.quick:
        args.runs, args.duration, args.fair_duration = 1, 5, 10

    if args.replot:
        return replot(args)
    if os.geteuid() != 0:
        print(red("Mininet needs root. Start it with:  sudo python3 " + os.path.basename(__file__)))
        sys.exit(1)

    here = os.path.dirname(os.path.abspath(__file__))
    out = args.outdir or os.path.join(here, "results_" + datetime.datetime.now().strftime("%Y%m%d_%H%M%S"))
    os.makedirs(out, exist_ok=True)
    sys.stdout = Tee(sys.stdout, os.path.join(out, "console.log"))
    lab = Lab(out)
    lab.note("started: " + " ".join(sys.argv))
    d_check, d_sweep, d_fair = (os.path.join(out, x) for x in ("01_lab_check", "02_loss_sweep", "03_fairness"))
    for x in (d_check, d_sweep, d_fair):
        os.makedirs(x, exist_ok=True)

    n_sweep = 2 * len(LOSSES) * args.runs
    eta = (n_sweep * (args.duration + 7) + len(FAIR_QUEUES) * (args.fair_duration + 8) + 60) / 60
    banner("TCP congestion control lab — CUBIC vs BBR (Reno fallback)")
    print(f"  Results folder : {out}")
    print(f"  Plan           : {n_sweep} sweep runs x {args.duration}s, "
          f"{len(FAIR_QUEUES)} fairness runs x {args.fair_duration}s  (≈ {eta:.0f} min + screenshot pauses)")
    print(f"  Stop any time  : Ctrl+C (partial results are still saved)")

    meta = {"started": now(), "losses": LOSSES, "rate_mbit": RATE_MBIT, "delay_ms": DELAY_MS,
            "sweep_queue": SWEEP_QUEUE, "fair_queues": FAIR_QUEUES, "runs": args.runs,
            "duration": args.duration, "fair_duration": args.fair_duration, "algs": ["cubic", "?"]}
    rows, fair, net = [], [], None
    shots = Shots(lab, args.screenshots)
    save_meta = lambda: json.dump(meta, open(os.path.join(out, "meta.json"), "w"), indent=2)

    try:
        with lab.step("lab check: tools and kernel", fatal=True):
            meta["algs"] = algs = lab_check_tools(lab, d_check)
        save_meta()
        with lab.step("build Mininet topology", fatal=True):
            net, h1, h2, s1 = build_net(lab, d_check)
        with lab.step("lab check: topology, link config, ping", fatal=True):
            check_topology(lab, net, h1, h2, s1, d_check, meta)
        save_meta()
        shots.take("01_lab_check")

        # ---------------------------------------------------------------- loss sweep
        banner(f"STEP 2/4  LOSS SWEEP — {algs[0].upper()} vs {algs[1].upper()}, "
               f"{args.runs} x {args.duration}s per loss level, queue {SWEEP_QUEUE}")
        k = 0
        for loss in LOSSES:
            ldir = os.path.join(d_sweep, f"loss_{loss:g}pct")
            os.makedirs(ldir, exist_ok=True)
            print(cyn(f"\n  ── Loss {loss:g}% ──"))
            link_ok = False
            with lab.step(f"set link loss={loss:g}%"):
                set_link(lab, SWEEP_QUEUE, loss, os.path.join(ldir, "tc_config.txt"))
                lab.run(f"ping -c 5 -i 0.2 {H2_IP}", host=h1, save=os.path.join(ldir, "ping.txt"))
                link_ok = True
            for r in range(1, args.runs + 1):
                for alg in algs:           # interleaved so slow drift affects both algorithms equally
                    k += 1
                    name = f"{alg}_run{r}"
                    print(f"\n  [{k}/{n_sweep}] {alg.upper()}  loss {loss:g}%  run {r}/{args.runs}")
                    row = {"alg": alg, "loss_pct": loss, "run": r, "status": "FAILED"}
                    if not link_ok:
                        row["status"] = "SKIPPED (link config failed)"
                    else:
                        first = (loss == LOSSES[0] and r == 1)
                        mid = (lambda a=alg: shots.take(f"live_test_{a}", blocking=False)) if first else None
                        with lab.step(f"loss sweep: {alg} loss={loss:g}% run {r}"):
                            res = run_flows(lab, h1, h2, [(alg, BASE_PORT)], args.duration,
                                            os.path.join(ldir, name), f"{alg} {loss:g}% r{r}", mid)[0]
                            row.update(status="ok", throughput_mbps=round(res["mbps"], 3),
                                       sender_mbps=round(res["sender_mbps"], 3), retransmits=res["retrans"],
                                       rtt_mean_ms=round(res["rtt_mean"], 2), rtt_min_ms=round(res["rtt_min"], 2),
                                       rtt_max_ms=round(res["rtt_max"], 2), qdisc_pkts=res["qdisc_pkts"],
                                       qdisc_drops=res["qdisc_drops"], cc_check=res["cc_check"], json=res["json"])
                            if res.get("mss"):
                                meta["mss"] = res["mss"]
                            print(grn(f"    ✔ {res['mbps']:.2f} Mb/s   retrans {res['retrans']}   "
                                      f"RTT mean {res['rtt_mean']:.1f} ms   qdisc drops {res['qdisc_drops']}"))
                    rows.append(row)
                    write_csv(os.path.join(out, "runs.csv"), RUN_FIELDS, rows)   # saved as we go
                    time.sleep(2)
        save_meta()
        print("\n" + summary_text(summarize(rows, algs, LOSSES), [], meta))
        shots.take("02_loss_sweep_summary")

        # ---------------------------------------------------------------- fairness
        banner(f"STEP 3/4  FAIRNESS — {algs[0].upper()} + {algs[1].upper()} together, "
               f"{args.fair_duration}s, 0% loss")
        for i, q in enumerate(FAIR_QUEUES):
            qdir = os.path.join(d_fair, f"queue_{q}")
            os.makedirs(qdir, exist_ok=True)
            print(cyn(f"\n  ── Queue {q} packets ──"))
            fr = {"queue_pkts": q, "alg_1": algs[0], "alg_2": algs[1], "status": "FAILED"}
            with lab.step(f"fairness queue={q}"):
                set_link(lab, q, 0, os.path.join(qdir, "tc_config.txt"))
                lab.run(f"ping -c 5 -i 0.2 {H2_IP}", host=h1, save=os.path.join(qdir, "ping.txt"))
                res = run_flows(lab, h1, h2, [(algs[0], BASE_PORT), (algs[1], BASE_PORT + 1)],
                                args.fair_duration, qdir, f"q{q}")
                x1, x2 = res[0]["mbps"], res[1]["mbps"]
                fr.update(status="ok", mbps_1=round(x1, 3), mbps_2=round(x2, 3), total_mbps=round(x1 + x2, 3),
                          jain_index=round(jain([x1, x2]), 4), json_1=res[0]["json"], json_2=res[1]["json"])
                print(grn(f"    ✔ {algs[0].upper()} {x1:.2f} Mb/s   {algs[1].upper()} {x2:.2f} Mb/s   "
                          f"total {x1 + x2:.2f}   Jain J = {fr['jain_index']:.3f}"))
                print(dim(f"      J = ({x1:.3f} + {x2:.3f})^2 / (2 * ({x1:.3f}^2 + {x2:.3f}^2))"))
            fair.append(fr)
            write_csv(os.path.join(out, "fairness.csv"), FAIR_FIELDS, fair)
            shots.take(f"0{3 + i}_fairness_q{q}" if f"0{3 + i}_fairness_q{q}" in SHOT_TEXT else f"fairness_q{q}")
            time.sleep(2)

    except FatalError as e:
        print(red(f"\n  Stopped: a required step failed ({e}). Details above and in errors.log."))
    except KeyboardInterrupt:
        lab.note("interrupted by user (Ctrl+C)")
        print(yel("\n  Interrupted by you (Ctrl+C). Saving what was collected so far..."))
    except Exception as e:
        lab.record_error(lab.step_name, e)
    finally:
        if net is not None:
            try:
                lab.note("Python: net.stop()")
                net.stop()
            except Exception as e:
                lab.record_error("stop Mininet", e)
        lab.run("mn -c", save=os.path.join(d_check, "mn_cleanup_end.txt"), timeout=180, echo=False)
        meta["finished"] = now()
        save_meta()

    try:
        if rows or fair:
            write_csv(os.path.join(out, "runs.csv"), RUN_FIELDS, rows)
            write_csv(os.path.join(out, "fairness.csv"), FAIR_FIELDS, fair)
            finish_outputs(lab, out, rows, fair, meta, args)
            if rows or fair:
                shots.take("05_final_summary")
    except KeyboardInterrupt:
        print(yel("  Skipped the rest of the summary."))

    banner("DONE")
    print(f"  Results:        {out}")
    print(f"  Commands+output: commands.log    Console: console.log    Summary: summary.txt")
    print(f"  Data:           runs.csv  summary.csv  fairness.csv  (raw iperf3 JSON / ss / tc / ping in subfolders)")
    if shots.manual:
        print(yel(f"  Manual screenshots expected in screenshots/: " + ", ".join(m.split()[0] for m in shots.manual)))
    if lab.errors:
        print(red(f"\n  {len(lab.errors)} problem(s) — full tracebacks in errors.log:"))
        for e in lab.errors:
            print(red(f"   #{e['n']} {e['step']}: {e['reason']}"))
            print(red(f"       at {e['loc']}; last command: {e['cmd']}"))
    else:
        print(grn("  No errors."))
    chown_to_user(out)


if __name__ == "__main__":
    main()
