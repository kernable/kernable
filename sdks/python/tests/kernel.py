"""Test helper: runs the real kernel binary (`cargo build` first) in a temp dir."""

import os
import shutil
import socket
import subprocess
import tempfile
import time


ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
WINDOWS = os.name == "nt"
#: The kernel binary: KERNABLE_TEST_KERNEL, else the debug build of this repository.
KERNABLE = os.environ.get("KERNABLE_TEST_KERNEL") or os.path.join(
    ROOT, "target", "debug", "kernable.exe" if WINDOWS else "kernable")
#: The test kernels listen on 127.0.0.1 ports: on Windows (no Unix sockets), or with
#: KERNABLE_TEST_TCP set (to check that path on Unix).
OVER_TCP = WINDOWS or bool(os.environ.get("KERNABLE_TEST_TCP"))


def temp_dir(prefix: str) -> str:
    """A new directory for a test; short on Unix, where socket paths are limited to ~104 bytes."""
    return tempfile.mkdtemp(prefix=prefix, dir=None if WINDOWS else "/tmp")


def free_port() -> int:
    """A free TCP port on 127.0.0.1 (free when asked)."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def gone_url(directory: str) -> str:
    """An address on this machine where no kernel listens, as the test kernels listen."""
    return f"127.0.0.1:{free_port()}" if OVER_TCP else f"unix:{directory}/gone.sock"


def connect(url: str, timeout: float | None = None) -> socket.socket:
    """A socket connected to the kernel at `url`: its Unix socket, or host and port."""
    if url.startswith("unix:"):
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(timeout)
        s.connect(url.removeprefix("unix:"))
        return s
    host, port = url.removeprefix("http://").rsplit(":", 1)
    return socket.create_connection((host, int(port)), timeout=timeout)


class TestKernel:
    def __init__(self, command_types: list[str], extra_flags: list[str] | None = None,
                 grants: list[str] | None = None):
        """The app key may run `command_types` and do everything else; `extra_flags` go to
        `kernable start`, e.g. `["--lease-ttl-ms", "500"]`; `grants` are more permissions for it,
        e.g. `["shop.*"]` for every action in the domain shop (files and cache too)."""
        self.dir = temp_dir("kn-")
        self.socket = f"{self.dir}/k.sock"
        self.url = f"127.0.0.1:{free_port()}" if OVER_TCP else f"unix:{self.socket}"
        #: One key for submitting, the worker and listeners; its grant lies next to it.
        self.app_key = f"{self.dir}/app.key"
        self.store = f"sqlite:{self.dir}/k.db"
        for name in ("root", "kernel", "app"):
            self._kernable("keys", "new", name)
        actions = ("submit", "subscribe", "listen", "query", "answer", "check", "vault_read", "vault_erase", "manage")
        self._kernable("grant", "root.key", "app.pub", f"run={','.join(command_types)}",
                       *(f"{a}=*" for a in actions), *(grants or []))
        self.flags = ["--root", "root.pub", "--store", self.store, "--listen", self.url,
                      "--checkpoint-interval-ms", "50", "--instance-key", "kernel.key", *(extra_flags or [])]
        self.process: subprocess.Popen | None = None
        self._watchdog: subprocess.Popen | None = None

    def _kernable(self, *args: str) -> str:
        return subprocess.run([KERNABLE, *args], cwd=self.dir, check=True,
                              capture_output=True, text=True).stdout

    def start(self) -> None:
        self.process = subprocess.Popen([KERNABLE, "start", *self.flags], cwd=self.dir,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self._watchdog = None if WINDOWS else _watchdog(self.process.pid)  # no sh on Windows
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                # Bounded: a refused connect on Windows takes seconds.
                connect(self.url, timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.02)
        raise RuntimeError("kernel did not start")

    def kill(self) -> None:
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        if self._watchdog:
            self._watchdog.kill()
            self._watchdog.wait()
            if self._watchdog.stdin:
                self._watchdog.stdin.close()
            self._watchdog = None

    def cli(self, *args: str) -> subprocess.CompletedProcess:
        """Runs `kernable <args>` in the kernel's directory."""
        return subprocess.run([KERNABLE, *args], cwd=self.dir, capture_output=True, text=True)

    def verify(self) -> subprocess.CompletedProcess:
        return subprocess.run([KERNABLE, "verify", self.store, f"{self.dir}/kernel.pub"],
                              capture_output=True, text=True)

    def dispose(self) -> None:
        self.kill()
        shutil.rmtree(self.dir, ignore_errors=True)


def _watchdog(pid: int) -> subprocess.Popen:
    """A shell reading a pipe from this process. However this process ends (a timeout, Ctrl-C,
    a crash), the pipe closes and the shell kills the kernel `pid`; kill the watchdog once the
    kernel is gone."""
    return subprocess.Popen(["sh", "-c", f"read _; kill -9 {pid} 2>/dev/null"],
                            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
