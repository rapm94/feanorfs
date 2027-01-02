#!/usr/bin/env python3
"""Exercise two private FeanorFS profiles over native TLS, locally or with SSH.

The second host runs only this checksum worker. No shell command, destination,
or path comes from a signal. Only the worker program and the temporary lab
invite use SSH stdin. All task inputs, results and signals travel via FeanorFS.
"""

import argparse
import hashlib
import ipaddress
import json
import os
import re
import secrets
import shlex
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

LOOPBACK = "127.0.0.1"
REQUEST = "verify-checksums-v1"
RESULT = "checksums-ready-v1"
CAPABILITY = "linux-check"
TIMEOUT = 90
ROUND_TIMEOUT = 240


class Failure(Exception):
    """Only fixed, non-sensitive diagnostics may leave the harness."""


def require(condition, message):
    if not condition:
        raise Failure(message)


def interrupted(_number, _frame):
    raise Failure("Test interrupted")


def profile(home):
    home.mkdir(mode=0o700)
    return dict(PATH=os.defpath, HOME=str(home), USERPROFILE=str(home), TMPDIR=str(home),
                FEANORFS_HOME=str(home / "state"), FEANORFS_CREDENTIAL_STORE="file",
                FEANORFS_NO_LAUNCH="1")


@contextmanager
def process(command, **kwargs):
    child = subprocess.Popen(command, stderr=subprocess.DEVNULL, **kwargs)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        if child.stdout:
            child.stdout.close()


@contextmanager
def hub(binary, root, address):
    with socket.socket() as sock:
        sock.bind((address, 0))
        port = sock.getsockname()[1]
    data = root / "hub-data"
    data.mkdir(mode=0o700)
    command = [binary, "serve", "--bind", address, "--port", str(port), "--data-dir", data]
    with process(command, env=profile(root / "hub-home"), cwd=root,
                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL) as server:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            require(server.poll() is None, "Hub exited during startup")
            try:
                ca = (data / "tls/ca-cert.pem").read_text()
                token = (data / "auth-token").read_text().strip()
                trust = ssl.create_default_context(cadata=ca)
                with socket.create_connection((address, port), timeout=1) as tcp:
                    with trust.wrap_socket(tcp, server_hostname=address):
                        break
            except OSError:
                time.sleep(0.1)
        else:
            raise Failure("Timed out waiting for the private TLS hub")
        require(token and server.poll() is None, "Hub is not ready")
        payload = dict(server_url=f"https://{address}:{port}", workspace_id="two-host",
                       server_token=token, encryption_key=secrets.token_hex(32),
                       tls_ca_pem=ca, ignore_policy="")
        yield port, b"fnr1-" + json.dumps(payload).encode().hex().encode() + b"\n"


class Client:
    def __init__(self, binary, root):
        self.binary = binary
        self.env = profile(root / "home")
        self.folder = root / "workspace"
        self.folder.mkdir(mode=0o700)

    def call(self, *args, invite=None):
        output = args[0] == "--json"
        cmd = args[1:] if output else args
        label = " ".join(cmd[:2] if cmd[0] == "agent" else cmd[:1])
        try:
            result = subprocess.run(
                [self.binary, *args], cwd=self.folder, env=self.env, timeout=TIMEOUT,
                input=invite, stdin=None if invite else subprocess.DEVNULL,
                stdout=subprocess.PIPE if output else subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            raise Failure(f"{label} timed out") from None
        require(result.returncode == 0, f"{label} failed (exit {result.returncode})")
        if output:
            return json.loads(result.stdout)

    def join(self, invite):
        self.call("start", "--no-watch", "--accept-join", "--invite-stdin", invite=invite)
        self.clean()

    def clean(self):
        require(self.call("--json", "conflicts") == [], "Unresolved conflicts")

    def sync(self):
        self.call("sync", "--no-watch")
        self.clean()

    def inbox(self, agent, after):
        args = ["--after", after] if after else []
        inbox = self.call("--json", "agent", "inbox", "--for", agent, *args)
        require(inbox["cursor_reset"] is False, "Inbox cursor was reset")
        require(re.fullmatch("[0-9a-f]{64}", inbox["cursor"]), "Invalid inbox cursor")
        return inbox["cursor"], inbox["messages"]

    def receive(self, agent, after, *, reply_to=None, worker=None, expect_announcement=False):
        deadline = time.monotonic() + ROUND_TIMEOUT
        announced = False
        while time.monotonic() < deadline:
            if worker and worker.poll() is not None and worker.returncode:
                raise Failure(f"Worker failed (exit {worker.returncode})")
            cursor, messages = self.inbox(agent, after)
            # The worker's capability announcement is itself a broadcast.
            # It may arrive alone or in the same delta as its first reply.
            for item in messages:
                if item["to"] == "*":
                    require(expect_announcement and not announced and
                            item["from"] == "fedora" and item["kind"] == "status" and
                            item["body"] == 'ffcap1:{"capabilities":["linux-check"]}',
                            "Unexpected capability announcement")
                    announced = True
            messages = [item for item in messages if item["to"] != "*"]
            if not messages:
                after = cursor
                time.sleep(0.2)
                continue
            require(len(messages) == 1, "Duplicate or unexpected signals")
            require(announced == expect_announcement, "Missing capability announcement")
            msg = messages[0]
            sender, kind, body = ("fedora", "result", RESULT) if reply_to else ("mac", "request", REQUEST)
            require((msg["from"], msg["to"], msg["kind"], msg["body"], msg["reply_to"]) ==
                    (sender, agent, kind, body, reply_to), "Unexpected signal or reply correlation")
            require(msg["message_id"] == cursor, "Signal is not at the expected head")
            require(self.inbox(agent, cursor) == (cursor, []), "Inbox replayed a consumed signal")
            return msg
        raise Failure("Timed out waiting for encrypted signal")


def files(folder):
    result = {}
    for path in folder.rglob("*"):
        require(not path.is_symlink(), "Unexpected link in workspace")
        if path.is_file():
            result[path.relative_to(folder).as_posix()] = path.read_bytes()
    return result


def report(inputs, request):
    hashes = {name: hashlib.sha256(data).hexdigest() for name, data in inputs.items()}
    return json.dumps(dict(checksums=hashes, request=request["message_id"],
                           snapshot=request["about_snapshot"]), sort_keys=True).encode() + b"\n"


def worker(binary, root):
    invite = sys.stdin.buffer.readline(16385)
    require(invite.startswith(b"fnr1-") and invite.endswith(b"\n"), "Invalid lab invite")
    client = Client(binary, root)
    client.join(invite)
    previous = {}
    results = {}
    after = None
    for number in (1, 2):
        request = client.receive("fedora", after)
        client.sync()
        data = files(client.folder)
        for name, expected in results.items():
            require(data.pop(name, None) == expected, "Prior result was lost")
        names = {"inputs/keep.bin", "inputs/edit.bin"}
        if number == 1:
            names.add("inputs/delete.bin")
            client.call("agent", "capabilities", "--for", "fedora", "--set", CAPABILITY)
        else:
            require(data.get("inputs/keep.bin") == previous["inputs/keep.bin"] and
                    data.get("inputs/edit.bin") != previous["inputs/edit.bin"], "Edit did not arrive")
        require(set(data) == names, "Input paths differ")
        previous = data
        name = f"result-{number}.json"
        results[name] = report(data, request)
        (client.folder / name).write_bytes(results[name])
        client.sync()
        require(files(client.folder) == {**data, **results}, "Worker files changed during sync")
        sent = client.call("--json", "agent", "send", "mac", "--from", "fedora",
                           "--kind", "result", "--reply-to", request["message_id"], RESULT)
        after = sent["message_id"]


# Python consumes exactly the harness source first. Neither the source nor the
# invite is interpolated into the SSH command. Never run commands from signals.
BOOTSTRAP = """\
import pathlib, signal, subprocess, sys, tempfile
def interrupted(*_):
    raise SystemExit(1)
for sig in (signal.SIGHUP, signal.SIGTERM):
    signal.signal(sig, interrupted)
with tempfile.TemporaryDirectory(prefix="feanorfs-worker-") as directory:
    script = pathlib.Path(directory) / "worker.py"
    script.write_bytes(sys.stdin.buffer.read(int(sys.argv[1])))
    with subprocess.Popen([sys.executable, "-I", "-B", script, "--worker", *sys.argv[2:]],
                          stdin=subprocess.PIPE) as child:
        try:
            child.communicate(sys.stdin.buffer.readline(16385))
        finally:
            if child.poll() is None:
                child.terminate()
        sys.exit(child.returncode)
"""


@contextmanager
def peer(args, port, invite):
    source = Path(__file__).resolve()
    if args.local:
        command = [sys.executable, "-I", "-B", source, "--worker", "--bin", args.bin]
        payload = invite
    else:
        script = source.read_bytes()
        launch = ["python3", "-I", "-B", "-c", BOOTSTRAP, str(len(script))]
        if args.remote_bin:
            launch.extend(["--bin", args.remote_bin])
        command = ["ssh", "-T", "-a", "-x", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
                   "-oForwardAgent=no", "-oControlPath=none", "-oExitOnForwardFailure=yes",
                   "-oConnectTimeout=15", "-oServerAliveInterval=10", "-oServerAliveCountMax=3"]
        if args.known_hosts:
            command.append(f'-oUserKnownHostsFile="{args.known_hosts}"')
        if not args.direct_ip:
            command.extend(["-R", f"{LOOPBACK}:{port}:{LOOPBACK}:{port}"])
        command.extend(["--", args.ssh, shlex.join(launch)])
        payload = script + invite
    env = {k: os.environ[k] for k in ("PATH", "HOME", "USER", "LOGNAME", "SSH_AUTH_SOCK")
           if k in os.environ}
    with process(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, env=env) as child:
        with child.stdin:
            child.stdin.write(payload)
        yield child
        require(child.wait(timeout=TIMEOUT) == 0, "Worker failed to finish")


def exercise(args, root):
    started = time.monotonic()
    mac = Client(args.bin, root)
    inputs = {f"inputs/{name}.bin": secrets.token_bytes(size)
              for name, size in (("edit", 8192), ("keep", 65536), ("delete", 1024))}
    (mac.folder / "inputs").mkdir()
    for name, data in inputs.items():
        (mac.folder / name).write_bytes(data)
    results = {}
    rounds = []
    with hub(args.bin, root, args.direct_ip or LOOPBACK) as (port, invite):
        mac.join(invite)
        with peer(args, port, invite) as child:
            for number in (1, 2):
                start = time.monotonic()
                if number == 2:
                    inputs["inputs/edit.bin"] = secrets.token_bytes(8192)
                    (mac.folder / "inputs/edit.bin").write_bytes(inputs["inputs/edit.bin"])
                    (mac.folder / "inputs/delete.bin").unlink()
                    del inputs["inputs/delete.bin"]
                    mac.sync()
                target = "fedora" if number == 1 else f"cap:{CAPABILITY}"
                request = mac.call("--json", "agent", "send", target,
                                   "--from", "mac", "--kind", "request", REQUEST)
                if number == 2:
                    require(request.get("routed_to") == "fedora", "Capability routing failed")
                message = mac.receive("mac", request["message_id"],
                                      reply_to=request["message_id"], worker=child,
                                      expect_announcement=number == 1)
                require(message["about_snapshot"] != request["message_id"], "Missing result snapshot")
                mac.sync()
                results[f"result-{number}.json"] = report(inputs, request)
                require(files(mac.folder) == {**inputs, **results}, "Result or workspace differs")
                rounds.append(dict(route=target, input_files=len(inputs),
                                   input_bytes=sum(map(len, inputs.values())),
                                   seconds=round(time.monotonic() - start, 3)))
    transport = "local" if args.local else ("tailscale" if args.direct_ip else "ssh")
    return dict(transport=transport, tls=True, rounds=rounds,
                results_verified=len(results), conflicts=0, cursor_checks=4,
                seconds=round(time.monotonic() - started, 3))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin", type=Path, help="Absolute path to the local FeanorFS executable")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local", action="store_true", help="Run the worker on this host")
    mode.add_argument("--ssh", metavar="USER@HOST", help="SSH target with a trusted host key")
    mode.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--remote-bin", help="Absolute path on the worker host, defaults to PATH")
    parser.add_argument("--known-hosts", type=Path, help="Trusted OpenSSH known_hosts file")
    parser.add_argument("--direct-ip", metavar="IP", help="With --ssh, bind TLS only to the local "
                        "Tailscale IPv4 address instead of reverse forwarding")
    args = parser.parse_args()
    if not args.bin and args.worker:
        args.bin = Path(shutil.which("feanorfs") or "")
    require(args.bin and args.bin.is_absolute() and args.bin.is_file() and os.access(args.bin, os.X_OK),
            "An absolute FeanorFS executable is required")
    require(not args.remote_bin or (args.ssh and Path(args.remote_bin).is_absolute()),
            "Use --remote-bin with --ssh and an absolute path")
    require(not args.known_hosts or (args.ssh and args.known_hosts.is_file()),
            "Use --known-hosts with --ssh and a trusted file")
    if args.known_hosts:
        args.known_hosts = args.known_hosts.resolve()
    if args.direct_ip is not None:
        require(args.ssh and ipaddress.IPv4Address(args.direct_ip) in ipaddress.ip_network("100.64.0.0/10"),
                "--direct-ip requires --ssh and a local Tailscale IPv4 address")
        args.direct_ip = str(ipaddress.IPv4Address(args.direct_ip))
    for sig in (signal.SIGHUP, signal.SIGTERM):
        signal.signal(sig, interrupted)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="feanorfs-two-host-") as directory:
        root = Path(directory).resolve()
        if args.worker:
            worker(args.bin, root)
        else:
            metrics = exercise(args, root)
            print(json.dumps(metrics, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except Failure as exc:
        sys.exit(str(exc))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        sys.exit("Two-host test failed during setup, execution or response validation")
