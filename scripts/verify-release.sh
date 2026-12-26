#!/usr/bin/env bash
# Checks a published release as a user gets it, outside this repository: the binary from
# install.sh on this machine, the SDKs from npm, PyPI, crates.io and the Go module proxy
# (installed into fresh projects, imported, their kit copied out), and the GitHub release. GitHub's release workflow
# runs it on a Linux, a macOS and a Windows runner (Git Bash; there install.ps1), scripts/release.sh
# on this machine; it can run on its own any time.
#
#   scripts/verify-release.sh <version>
#
# A registry may show a new version some minutes late (npm stages it): each is asked again for
# up to 15 minutes.
set -euo pipefail
export PIP_DISABLE_PIP_VERSION_CHECK=1
VERSION=${1:?usage: scripts/verify-release.sh <version>}
SITE=https://kernable.com
DIR=$(mktemp -d /tmp/kv-XXXX)
trap 'rm -rf "$DIR"' EXIT
cd "$DIR"
fail() { echo "FAILED: $*" >&2; exit 1; }
case "$(uname -s)" in MINGW* | MSYS* | CYGWIN*) WINDOWS=1 ;; *) WINDOWS=0 ;; esac
# Python: `python` and the venv's Scripts\ on Windows.
if [ $WINDOWS = 1 ]; then PYTHON=python VENV_BIN=Scripts; else PYTHON=python3 VENV_BIN=bin; fi
ok() { echo "  ok  $*"; }

# Asks `check` (a command) every 30 s for up to 15 minutes.
eventually() {
  local what=$1
  shift
  for _ in $(seq 30); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 30
  done
  fail "$what: still missing after 15 minutes"
}

echo "== kernable $VERSION as a user gets it"

latest=$(curl -fsSL "$SITE/download/latest")
[ "$latest" = "$VERSION" ] || fail "$SITE/download/latest says $latest"
ok "download/latest is $VERSION"

if [ $WINDOWS = 1 ]; then
  KERNABLE_INSTALL=$(cygpath -w "$DIR/bin") powershell -NoProfile -ExecutionPolicy Bypass \
    -Command "irm $SITE/install.ps1 | iex" >/dev/null || fail "install.ps1"
  installer=install.ps1
else
  curl -fsSL "$SITE/install.sh" | KERNABLE_INSTALL="$DIR/bin" sh >/dev/null
  installer=install.sh
fi
"$DIR/bin/kernable" --version | grep -q "$VERSION" || fail "$installer installed $("$DIR/bin/kernable" --version)"
ok "$installer on $(uname -sm)"

eventually "@kernable/sdk@$VERSION on npm" npm view "@kernable/sdk@$VERSION" version
mkdir npm && (cd npm && npm init -y >/dev/null && npm pkg set type=module \
  && npm install --silent --no-audit --no-fund "@kernable/sdk@$VERSION" \
  && node -e 'import("@kernable/sdk").then(m => { if (!m.Kernable || !m.domain) process.exit(1) })' \
  && node_modules/.bin/kernable-sdk add kit >/dev/null && [ -f kit/README.md ]) \
  || fail "@kernable/sdk@$VERSION: install, import or kit"
ok "npm: @kernable/sdk $VERSION installs, imports, carries its kit"

pypi() { curl -fsS -o /dev/null "https://pypi.org/pypi/kernable-sdk/$VERSION/json"; }
eventually "kernable-sdk $VERSION on PyPI" pypi
$PYTHON -m venv py
# The index's simple pages may lag its JSON: install until it finds the version.
eventually "pip install kernable-sdk==$VERSION" "py/$VENV_BIN/python" -m pip install -q --no-cache-dir "kernable-sdk==$VERSION"
(mkdir pykit && cd pykit && "../py/$VENV_BIN/python" -c 'from kernable import Kernable, domain' \
  && "../py/$VENV_BIN/kernable-sdk" add kit >/dev/null && [ -f kit/README.md ]) \
  || fail "kernable-sdk $VERSION: import or kit"
ok "PyPI: kernable-sdk $VERSION installs, imports, carries its kit"

for crate in kernable-core kernable-sdk-macros kernable-sdk; do
  crate_ok() { curl -fsS -o /dev/null -A 'kernable-release-check' "https://crates.io/api/v1/crates/$crate/$VERSION"; }
  eventually "$crate $VERSION on crates.io" crate_ok
done
cargo new -q --vcs none rs
(cd rs && cargo add -q "kernable-sdk@=$VERSION" && CARGO_TARGET_DIR="$DIR/rs-target" cargo check -q) \
  || fail "kernable-sdk $VERSION from crates.io does not build"
ok "crates.io: kernable-sdk $VERSION builds in a new project"

GOMOD=github.com/kernable/kernable/sdks/go
gomod() { (cd "$DIR" && GOPROXY=https://proxy.golang.org GOFLAGS=-mod=mod go list -m "$GOMOD@v$VERSION"); }
eventually "$GOMOD@v$VERSION on the Go module proxy" gomod
mkdir gomod
(cd gomod && go mod init example.com/verify 2>/dev/null \
  && go get "$GOMOD@v$VERSION" 2>/dev/null \
  && go run "$GOMOD/cmd/kernable-sdk@v$VERSION" add kit >/dev/null && [ -f kit/README.md ] \
  && printf '%s\n' 'package main' '' 'import (' '	kernable "github.com/kernable/kernable/sdks/go"' \
    '	"example.com/verify/kit"' ')' '' 'func main() { _ = kernable.NewDomain("demo"); _ = kit.KitDomains() }' > main.go \
  && go mod tidy 2>/dev/null && go vet ./... && go build -o /dev/null .) \
  || fail "$GOMOD@v$VERSION: get, build or kit"
ok "Go: $GOMOD v$VERSION builds in a new module, carries its kit"

assets=$(gh release view "v$VERSION" -R kernable/kernable --json assets -q '.assets | length')
[ "$assets" -ge 6 ] || fail "the GitHub release v$VERSION has $assets files, not the 5 archives and SHA256SUMS"
gh release view "v$VERSION" -R kernable/kernable --json assets -q '.assets[].name' \
  | grep -qx "kernable-$VERSION-x86_64-pc-windows-msvc.zip" || fail "the GitHub release v$VERSION has no Windows zip"
ok "GitHub release v$VERSION with $assets files"

echo "== kernable $VERSION verified"
