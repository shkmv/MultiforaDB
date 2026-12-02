#!/bin/sh
#
# Verify deploy/multiforadb.service as an installed system service, the way
# its header comment tells an operator to install it: a dedicated system
# account, /var/lib/multiforadb, /usr/local/bin/multiforadb, port 27017.
#
#   zig build && sudo sh deploy/verify-systemd.sh zig-out/bin/multiforadb
#
# Checks: start as the account, data written by a client, restart, SIGKILL
# recovery through Restart=on-failure, clean stop (drain + final checkpoint,
# exit 0), start again. Everything it installs is removed on exit, and it
# refuses to run if any of it already exists on the host.

# shellcheck disable=SC2016,SC2034 # check() evals its single-quoted condition
set -eu

bin=${1:-}
unit=/etc/systemd/system/multiforadb.service
root=$(cd "$(dirname "$0")/.." && pwd)
pass=0
fail=0

die() { printf 'verify-systemd: %s\n' "$*" >&2; exit 1; }
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$*"; }
bad() { fail=$((fail + 1)); printf 'FAIL %s\n' "$*"; }
check() { if eval "$2"; then ok "$1"; else bad "$1"; fi; }

[ "$(id -u)" -eq 0 ] || die "run as root: sudo sh $0 $bin"
[ -n "$bin" ] && [ -x "$bin" ] || die "usage: sudo sh $0 path/to/multiforadb"
for path in "$unit" /usr/local/bin/multiforadb /var/lib/multiforadb; do
    [ ! -e "$path" ] || die "$path already exists; this script only verifies a clean host"
done
! id multiforadb >/dev/null 2>&1 || die "user multiforadb already exists"
! ss -ltn | grep -q ':27017 ' || die "port 27017 is in use"

cleanup() {
    systemctl disable --now multiforadb >/dev/null 2>&1 || true
    rm -f "$unit" /usr/local/bin/multiforadb
    systemctl daemon-reload
    userdel multiforadb 2>/dev/null || true
    rm -rf /var/lib/multiforadb
}
trap cleanup EXIT

# The install steps, verbatim from the unit's header.
install -m 0755 "$bin" /usr/local/bin/multiforadb
cp "$root/deploy/multiforadb.service" "$unit"
useradd --system --home /var/lib/multiforadb --shell /usr/sbin/nologin multiforadb
install -d -o multiforadb -g multiforadb -m 0700 /var/lib/multiforadb
systemctl daemon-reload
systemctl enable --now multiforadb

since=$(date '+%Y-%m-%d %H:%M:%S')
prop() { systemctl show -P "$1" multiforadb; }
wait_up() {
    i=0
    while ! ss -ltn | grep -q '127.0.0.1:27017 '; do
        i=$((i + 1)); [ $i -le 100 ] || return 1; sleep 0.1
    done
}
# Client: insert N docs under a unique index, or count them. Prints the count.
client() {
    NODE_PATH="$root/tests/e2e/node_modules" node -e '
        const { MongoClient } = require("mongodb");
        (async () => {
            const c = new MongoClient("mongodb://127.0.0.1:27017", { directConnection: true });
            const coll = c.db("verify").collection("docs");
            if (process.argv[1] === "write") {
                await coll.createIndex({ k: 1 }, { unique: true });
                const docs = [];
                for (let i = 0; i < 1000; i++) docs.push({ k: i, pad: "x".repeat(200) });
                await coll.insertMany(docs);
            }
            console.log(await coll.countDocuments());
            await c.close();
        })().catch((e) => { console.error(e.message); process.exit(1); });
    ' "$1"
}

check "listens on 127.0.0.1:27017" wait_up
check "runs as user multiforadb" '[ "$(ps -o user= -p "$(prop MainPID)")" = multiforadb ]'
check "data dir is 0700 multiforadb" \
    '[ "$(stat -c %a:%U /var/lib/multiforadb)" = 700:multiforadb ]'
check "client writes 1000 docs" '[ "$(client write)" = 1000 ]'

systemctl restart multiforadb
check "restart: up again" wait_up
check "restart: 1000 docs" '[ "$(client count)" = 1000 ]'

old=$(prop MainPID)
kill -9 "$old"
sleep 7 # RestartSec=5s
check "SIGKILL: restarted by Restart=on-failure" \
    '[ "$(prop MainPID)" != 0 ] && [ "$(prop MainPID)" != "$old" ] && [ "$(prop NRestarts)" -ge 1 ]'
check "SIGKILL: up again" wait_up
check "SIGKILL: 1000 docs" '[ "$(client count)" = 1000 ]'

systemctl stop multiforadb
check "stop: exit status 0" '[ "$(prop ExecMainStatus)" = 0 ] && [ "$(prop Result)" = success ]'
check "stop: drained and checkpointed" \
    'journalctl -u multiforadb --since "$since" -o cat | grep -q "shutdown complete"'
check "stop: no failed checkpoint" \
    '! journalctl -u multiforadb --since "$since" -o cat | grep -q "shutdown checkpoint failed"'

systemctl start multiforadb
check "start after stop: up" wait_up
check "start after stop: 1000 docs" '[ "$(client count)" = 1000 ]'

printf '\n%d passed, %d failed (systemd %s)\n' "$pass" "$fail" \
    "$(systemctl --version | sed -n '1s/^systemd \([^ ]*\).*/\1/p')"
[ "$fail" -eq 0 ]
