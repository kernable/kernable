#!/usr/bin/env bash
# Builds the SDK packages (npm tarball, Python wheel), installs them into fresh projects outside
# the repository and runs a small app against a real kernel: a TypeScript worker writes events,
# a Python read model reads them, a Go program (the Go module as a user's module requires it,
# here from the repository) asks too. Needs network for the packages' dependencies.
set -euo pipefail
export PIP_DISABLE_PIP_VERSION_CHECK=1

ROOT=$(cd "$(dirname "$0")/.." && pwd)
DIR=$(mktemp -d /tmp/kp-XXXX)
KERNEL_PID=
cleanup() { [ -n "$KERNEL_PID" ] && kill "$KERNEL_PID" 2>/dev/null; rm -rf "$DIR"; }
trap cleanup EXIT

cargo build -q --manifest-path "$ROOT/Cargo.toml"
make -s -C "$ROOT" py
(cd "$ROOT/sdks/typescript" && npm pack --silent --pack-destination "$DIR" >/dev/null)
# The wheel as the release builds it: with the kit packed in (pack_kit.py), removed after.
(cd "$ROOT/sdks/python" && .venv/bin/python pack_kit.py >/dev/null)
"$ROOT/sdks/python/.venv/bin/pip" wheel -q "$ROOT/sdks/python" -w "$DIR" --no-deps
rm -rf "$ROOT/sdks/python/build" "$ROOT/sdks/python/"*.egg-info "$ROOT/sdks/python/kernable/_kit"

# A kernel trusting one root key, and one app key for everything, granted by the root.
cd "$DIR"
K="$ROOT/target/debug/kernable"
for name in root kernel app; do "$K" keys new "$name" >/dev/null; done
"$K" grant root.key app.pub 'submit=*' 'run=demo.*' 'listen=*' 'query=*' 'answer=demo.*' >/dev/null
"$K" start --root root.pub --store sqlite:k.db --listen "unix:$DIR/k.sock" --instance-key kernel.key 2>kernel.log &
KERNEL_PID=$!
for _ in $(seq 50); do [ -S k.sock ] && break; sleep 0.1; done

# Python: a read model of the demo domain answering demo.GetTotal, installed from the wheel.
# With the oldest grpcio the package allows: its generated code must run on it.
GRPC_FLOOR=$(sed -n 's/.*"grpcio>=\([0-9.]*\)".*/\1/p' "$ROOT/sdks/python/pyproject.toml")
python3 -m venv py && py/bin/pip install -q --disable-pip-version-check kernable_sdk-*.whl "grpcio==$GRPC_FLOOR.*"
# Each package carries its kit: `kernable-sdk add kit` copies it into a project.
(mkdir kit-py && cd kit-py && ../py/bin/kernable-sdk add kit >/dev/null && [ -f kit/README.md ]) \
  || { echo "the Python package has no kit (kernable-sdk add kit)" >&2; exit 1; }
cat > model.py <<'PY'
import sys
from kernable import Kernable, domain
totals = {}
model = domain("demo").read_model("totals")

@model.on("Incremented")
def _(data, evt):
    totals[evt.aggregate_id] = totals.get(evt.aggregate_id, 0) + data["by"]

@model.query("GetTotal")
def _(data):
    return totals.get(data["id"], 0)

Kernable(sys.argv[1], "app.key").listener(model).run()
PY
py/bin/python model.py "unix:$DIR/k.sock" 2>model.log &
MODEL_PID=$!

# TypeScript: a worker, two settling submits and a query, installed from the tarball.
npm init -y >/dev/null && npm pkg set type=module && npm install --silent kernable-sdk-*.tgz
(mkdir kit-ts && cd kit-ts && ../node_modules/.bin/kernable-sdk add kit >/dev/null && [ -f kit/README.md ]) \
  || { echo "the npm package has no kit (kernable-sdk add kit)" >&2; exit 1; }
cat > app.js <<'JS'
import { Kernable, domain } from "@kernable/sdk";
const counter = domain("demo").aggregate("Counter", 0)
  .apply("Incremented", (n, e) => n + e.by)
  .command("Increment", (n, cmd) => [{ type: "Incremented", data: { by: cmd.by } }]);
const kernable = new Kernable({ url: process.argv[2], key: "app.key" });
const worker = kernable.worker(counter);
const running = worker.run();
await worker.ready;
// Wait for the Python read model to answer.
for (let i = 0; ; i++) {
  try { await kernable.query({ domain: "demo", type: "GetTotal", data: { id: "c1" } }); break; }
  catch (err) { if (i > 100) throw err; await new Promise((r) => setTimeout(r, 100)); }
}
for (const by of [2, 3]) {
  const outcome = await kernable.submit({ domain: "demo", aggregateType: "Counter", aggregateId: "c1", type: "Increment", data: { by } });
  if (!outcome.committed) throw new Error(outcome.message);
}
console.log(await kernable.query({ domain: "demo", type: "GetTotal", data: { id: "c1" } }));
worker.stop();
await running;
kernable.close();
JS
RESULT=$(node app.js "unix:$DIR/k.sock")

# Go: a module of its own requiring the SDK (from the repository: a Go module is published as its
# tag), the kit copied in by kernable-sdk, and a query to the Python read model.
mkdir go && (cd go && go mod init example.com/check >/dev/null 2>&1 \
  && go mod edit -require github.com/kernable/kernable/sdks/go@v0.0.0 -replace "github.com/kernable/kernable/sdks/go=$ROOT/sdks/go" \
  && (cd "$ROOT/sdks/go" && go run ./cmd/kernable-sdk add kit "$DIR/go/kit" >/dev/null) && [ -f kit/README.md ] \
  && cat > main.go <<'GO'
package main

import (
	"context"
	"fmt"
	"os"

	kernable "github.com/kernable/kernable/sdks/go"
	"example.com/check/kit"
)

func main() {
	_ = kit.KitDomains()
	c, err := kernable.New(kernable.Options{URL: os.Args[1], Key: "../app.key"})
	if err != nil {
		panic(err)
	}
	total, err := c.Query(context.Background(), kernable.Query{Domain: "demo", Type: "GetTotal", Data: map[string]string{"id": "c1"}})
	if err != nil {
		panic(err)
	}
	fmt.Println(string(total))
}
GO
) || { echo "the Go module or its kit did not set up" >&2; exit 1; }
GO_RESULT=$(cd go && go mod tidy >/dev/null 2>&1 && go vet ./... && go run . "unix:$DIR/k.sock") \
  || { echo "the Go module, its kit or the query failed" >&2; exit 1; }
kill $MODEL_PID 2>/dev/null || true
wait $MODEL_PID 2>/dev/null || true
[ "$RESULT" = "5" ] || { echo "unexpected answer: $RESULT"; exit 1; }
[ "$GO_RESULT" = "5" ] || { echo "unexpected answer in Go: $GO_RESULT"; exit 1; }
echo "packages OK: npm $(ls kernable-sdk-*.tgz), wheel $(ls kernable_sdk-*.whl), the Go module with its kit; TypeScript worker -> Python read model -> TypeScript and Go queries: $RESULT"
