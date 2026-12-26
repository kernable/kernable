# Run kernable on Windows

The kernel runs natively on Windows 10 and 11 (x64; Windows 11 on Arm runs it emulated), for development and for a single kernel on one machine. Your business logic and read models connect to it as anywhere else, in TypeScript, Python, Rust or Go. Servers in production, pairs and the node stay on Linux: on Windows, run those in [WSL](https://learn.microsoft.com/windows/wsl/install), with the Linux commands.

## Install

In PowerShell:

```powershell
irm https://kernable.com/install.ps1 | iex
kernable --version
```

The script downloads the Windows archive of the latest release, checks it against the release's `SHA256SUMS`, puts `kernable.exe` into `%LOCALAPPDATA%\kernable\bin` and adds that folder to your user's `PATH` (no administrator needed; new terminals find it, the one you ran it in at once). Run it again to update; stop a running kernel first, as Windows does not replace a program that runs.

A version of your choice, or another folder:

```powershell
$env:KERNABLE_VERSION = "0.7.0"
$env:KERNABLE_INSTALL = "C:\tools\kernable"
irm https://kernable.com/install.ps1 | iex
```

The archive is also on each [GitHub release](https://github.com/kernable/kernable/releases/latest): `kernable-<version>-x86_64-pc-windows-msvc.zip`, with `kernable.exe` in it. `kernable.exe` is not code-signed. A copy downloaded with a browser may make SmartScreen ask before it first runs ("Windows protected your PC": **More info**, **Run anyway**), or `Unblock-File .\kernable.exe` once; the install script's copy does not. Check a downloaded archive against `SHA256SUMS` with `Get-FileHash <archive>`.

## Start

```powershell
mkdir kernable-demo
cd kernable-demo
kernable start --dev
```

The same as on macOS and Linux: [Getting started](/start/getting-started) goes on from here. The kernel listens on `127.0.0.1:7233`, for this machine only, and the UI on `http://127.0.0.1:7234`. On an address other machines reach, the kernel needs mutual TLS ([Mutual TLS with your own PKI](/run/tls)), and Windows Firewall may ask the first time whether to let it listen there.

**Ctrl+C** or **Ctrl+Break** stops the kernel as SIGTERM does on Linux: it refuses new requests, lets running ones finish for `--drain-timeout-ms` (default 10 s), stores its state and exits. Closing its window or shutting Windows down starts the same stop, but Windows gives a program only about 5 seconds for it: stop the kernel with Ctrl+C first.

## What is different on Windows

| On Linux and macOS | On Windows |
| --- | --- |
| `--listen unix:<path>`, and SDKs that connect to `unix:<path>` | `host:port` only: `127.0.0.1:<port>` for this machine |
| `--admin-socket` | Not there: leave it empty |
| `kernable node`, `kernable node join`, `kernable expose` | Not there: in WSL, or on a Linux machine ([Run kernable on your own servers](/run/self-host)) |
| A [standby](/run/standby), relays and read-only copies on their own machines | Not supported on Windows: run them on Linux |
| SIGHUP reads the keys again ([Trust and keys](/run/keys)) | The keys are read when the kernel starts: restart it |
| SIGUSR1 hands the stores to a new kernel binary | Not there: stop the kernel, then start the new one |
| Key files readable by their owner only (mode 600) | The folder's permissions apply: keep keys in your user profile, which only you can read |
| The process's CPU time and memory in the metrics | Empty |

`kernable cloud login` keeps its session in `%APPDATA%\kernable`.
