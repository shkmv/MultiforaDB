# Distribution design review — how the database is installed and updated

Every milestone row is closed and there is still no way to install this. The
only documented path was `git clone` + `zig build`, which asks a stranger to
acquire a pinned toolchain before running a database. This is the write-up for
`install.sh`, `tools/release.sh`, and the one flag they needed.

It is a shorter review than the milestone ones because the engine is untouched:
the whole change is one new CLI flag, two shell scripts, and a decision about
where bytes are hosted. What earns a review is that four assumptions about the
infrastructure were wrong, and three of them were wrong in the same direction —
the obvious guess was GitHub-and-GitLab-shaped, and the actual forge is neither.

---

## 1. Four things measured before anything was written

**The forge is Gitea 1.25.5, not GitLab.** The remote is
`git@git.codelab.vc:dev/MultiforaDB.git` — SSH-only, so nothing in the
repository records which forge answers on that host, and the hostname invites
the GitLab guess. Every GitLab URL shape is wrong here:

| | GitLab (guessed) | Gitea (actual) |
|---|---|---|
| API | `/api/v4/projects/:id/releases` | `/api/v1/repos/dev/MultiforaDB/releases` |
| raw file | `/-/raw/main/install.sh` | `/dev/MultiforaDB/raw/branch/main/install.sh` |
| asset | `/-/releases/:tag/downloads/:name` | `/dev/MultiforaDB/releases/download/:tag/:name` |

The GitLab-shaped raw URL returns 404 against this host. A `curl | sh` one-liner
is a URL in a README that nobody re-derives, so getting this from the live host
rather than from habit was the difference between a working line and a 404.

**Historical observation; rechecked 2026-10-12:** the repository is now private.
Its authenticated API reports `private: true`, and anonymous API requests return
404. The public installer requires an accessible release channel before public
distribution. The current git remote uses HTTPS; the SSH URL below records the
original setup. Repository visibility has not been changed by the agent.

**At this review's original measurement the repository was public and anonymously readable over HTTPS.** `visibility:
"public"`, `has_releases: true`. The releases API, the raw-file path and the
source archive each answer 200 with no credentials. This is what makes the
conventional design possible at all: had it been private, `install.sh` would have
needed a token, and a token in an install one-liner is not an installer.

**`/releases/latest` answers 404 when no release exists.** That is the state
today: `/releases` is `[]`, `/tags` is `[]`. A 404 from a release API is
indistinguishable from a mistyped URL or a renamed repository, and "404" is the
least useful thing an installer can print to a user who has just pasted a
command. So the failure is disambiguated deliberately: on any failure from
`/releases/latest`, the installer asks `/releases?limit=1`, which answers **200
with `[]`** when nothing is published. An empty list is unambiguous, and unlike a
status code it survives `wget`, which cannot report one. Only then does it say
"no release has been published yet" and name `--build-from-source` as the way
forward. Anything else is reported as unreachable, with the status.

**The binary could not report its own version.** There was no `--version`;
`multifora_version` was printed only after `Engine.open` returned
(`src/main.zig`). An updater that cannot ask what is installed can only reinstall
blindly, so re-running the one-liner could never be idempotent. Hence the flag.

---

## 2. `--version`, and why it is answered before the engine opens

```zig
if (opts.version) {
    try std.Io.File.writeStreamingAll(.stdout(), init.io, version_line);
    return;
}
```

Placed before `Engine.open`, not after. `Engine.open` creates the log and its
`.data` sidecar if they are absent, so a `--version` handled after it would make
`multiforadb --version` a command that leaves two files in whatever directory it
was run in — including, for a default invocation, a 17 MB one. The check in the
verification recipe is therefore `ls` in an empty directory, not just the output.

`version_line` is a comptime concatenation rather than a `bufPrint`, because the
version is a comptime constant: there is no buffer to size and no format call
that could fail, so the one-line output has no error path at all.

Its shape is a contract, stated in `AGENTS.md` and in a comment above the
constant: `install.sh` reads field 2. Appending a build date or a target triple
to that line would silently break upgrade detection, which is exactly the kind of
change that looks harmless in a diff.

It reports `mongo.commands.multifora_version`, the same constant `buildInfo`
puts on the wire, so the flag and the server cannot disagree about what they are.

## 3. The version lives in three places, and the release gate is where they meet

`src/commands.zig`'s `multifora_version` is wire-facing. `build.zig.zon`'s
`.version` is the package manifest. A release adds a third, the git tag. Nothing
holds them in step.

Deriving the constant from `build.zig.zon` through `addOptions` would delete the
class of bug outright, and it was not done: it converts a wire-facing compile-time
literal into a build option and has to be threaded through the `capi` and `wasm`
modules as well. The single moment the three can diverge is a release, so
`tools/release.sh` refuses to build unless all three agree, printing all three
values. That buys the same safety for three lines of `sed` and leaves the
constant a literal. Recorded here so the alternative is not silently
re-litigated.

## 4. Prebuilt binaries, and a local release script rather than CI

Zig cross-compiles the whole matrix from one host with no sysroot and no
emulation, and `build.zig.zon` has **no dependencies**, so a release is four
`zig build -Dtarget=...` invocations. Measured, from the dev Mac:

| target | binary | tarball |
|---|---|---|
| `x86_64-linux-musl` | 11.5 MB, static ELF | 3.3 MB |
| `aarch64-linux-musl` | 12.1 MB, static ELF | 3.3 MB |
| `aarch64-macos` | 2.0 MB, Mach-O | 876 KB |
| `x86_64-macos` | 2.2 MB, Mach-O | 956 KB |

musl is named explicitly even though the server module does not link libc, so
these are static either way — pinning the ABI keeps that from resting on a
default. The Linux binaries are five times the macOS ones because they carry
their debug info inline where Mach-O keeps it in a separate dSYM. It is kept:
a database that panics is precisely when a symbolised trace is worth 9 MB.

`has_actions: true` says Gitea Actions is enabled on the repo, but whether a
*runner* is registered on this instance is not observable through the API and
could not be verified. A local script depends on nothing but a Zig and a token,
so it works today and keeps working; wiring it into `.gitea/workflows/` later
runs the same script rather than replacing it.

Publishing has two paths, detected in order and forceable with `--via`.

**`tea`, Gitea's own CLI, is preferred, because then no credential is part of
this system at all.** `tea` keeps its own login, so the script passes no token,
reads no token from the environment, and leaves none in shell history — it
constructs `tea releases create --tag ... --asset ...` and the credential never
crosses the boundary. Detection is `tea login list -o simple` containing the
host, so a `tea` that is installed but not logged in falls through rather than
failing at the upload.

**`GITEA_TOKEN` over `/api/v1` is the fallback**, for a machine without tea such
as a CI runner. It is read from the environment and never taken as a flag, so it
stays out of shell history there too. With neither available the script refuses
before building anything and prints both remedies.

The tag is pushed by the script under both paths rather than left to Gitea. Both
`tea releases create` and the API will create a missing tag server-side, but a
server-side tag points at whatever the default branch held at that moment, while
this one is the commit that was actually built and gated — and the local
repository ends up holding the tag too.

## 5. Verify before you swap

The installer keeps versions side by side and activates one with a symlink:

```
~/.multiforadb/
  bin/multiforadb        -> ../versions/0.1.0/multiforadb
  versions/0.1.0/multiforadb
  versions/0.0.1/multiforadb    kept, so --rollback is a link move
```

The link is written under a temporary name and `mv -f`'d into place, because
`rename(2)` is atomic and `ln -sfn` onto an existing path is not everywhere: a
reader sees the old binary or the new one, never a missing `bin/multiforadb`.

**The ordering of verification against activation was a real bug, found by
feeding the installer a deliberately mislabelled asset.** The first version
activated the new symlink and *then* checked that the binary agreed with the
version it claimed — so a tarball named `0.2.0` containing a `0.1.0` binary was
refused with a correct message while already being the active install. The check
now runs on the staged binary in `versions/<v>/` before the link moves, and a
failure discards the staged directory, because keeping it would let a later
`--rollback` activate the very binary just refused.

That failure mode is not hypothetical for a release built by a script: a
mislabelled asset is what a botched `tools/release.sh` run produces.

The same distinction shapes where the mismatch policy lives. `verify_version`
reports and returns non-zero rather than exiting, because the right answer
differs by caller: a fresh download is discarded, while an already-installed
rollback target is left alone. A version installed before `--version` existed is
a legitimate rollback target, so there the inability to answer is reported
rather than treated as a failure.

Rollback records what it replaced, so a second `--rollback` returns instead of
going nowhere. Pruning keeps three versions and orders them by mtime, not by
version string: `sort -V` is absent from BSD sort, and install order is what
rollback actually means.

## 6. Integrity, not authenticity — said plainly

`install.sh` verifies a download against the `SHA256SUMS` published with the
release, and refuses to install if the release publishes none. That detects a
corrupted or truncated transfer. It is **not** a signature: the checksums come
from the same host as the tarballs, so a compromised forge serves both. Signing
with `minisign` or a detached GPG signature is the fix and is deferred.

This is written in the README as well as here, because a checksum in an
installer reads as more assurance than it is, and the project's habit is to say
what a mechanism does not cover rather than let a green line imply it.

The verification path is covered by a `MULTIFORADB_TEST_CORRUPT` hook that
corrupts the computed digest, so the recipe proves the comparison *fires* rather
than proving only that a good download passes. It was run: the installer refuses
and leaves the previously active version linked.

## 7. Windows is refused, which is amendment A6 applied to a build target

`src/pager.zig:90` selects the backing as `.mmap` for every non-wasm target, and
those arms call `std.posix.mmap`, `munmap` and `msync`. Windows has none of them,
so `-Dtarget=x86_64-windows` does not compile — this is not a packaging gap.

The tempting workaround is the `.buffer` backing, which already exists. It is not
a substitute, and that file says why in its own words: one heap allocation stands
in for the mapping, and "It is not a deployment... nothing about `.buffer` is a
durability guarantee." Shipping it as the Windows build would advertise a
tens-of-GB database that is capped by RAM and survives nothing — an empty answer
dressed as a real one, which A6 exists to forbid.

So: `install.sh` refuses on `MINGW*|MSYS*|CYGWIN*` with the reason rather than a
404, `install.ps1` is a refusal that explains itself and points at WSL2, and a
Win32 `CreateFileMapping`/`MapViewOfFile` backing is recorded as deferred in
PLAN §6. It is genuine storage work with crash-recovery consequences, and by D8
it owes its own review before any of it is relied on. The server's `std.Io`
networking path on Windows is also unverified, so the pager is not the only
unknown.

## 8. The source fallback, and the bootstrapping case it exposed

Toolchain update, 2026-10-12: the installer now pins Zig **0.17.0**, matching
`mise.toml`, CI, and Docker, and builds with `-Doptimize=fast`. The account
below records the original 0.16 implementation and its verification.
The source archive is fetched first and its compiler pin is read before
downloading Zig, so older tags still use 0.16 and `ReleaseFast`.

With no release published — the state today — or on `--build-from-source`, the
installer fetches Zig **0.16.0** from `ziglang.org/download/index.json`, verifies
it against the `shasum` the index publishes per target, fetches the source
archive, and builds `ReleaseFast`. The toolchain is pinned rather than taken from
PATH because AGENTS.md pins it and 0.16 is a breaking release; a system `zig` of
0.15 would fail in a way that looks like a source problem.

Running it surfaced a case worth keeping: building from `main` produced a binary
with **no `--version`**, because that flag is what this very change adds. An
installer that requires the flag cannot install any revision older than itself.
So a build whose binary cannot answer falls back to `.version` from the source
tree's `build.zig.zon` — which is present, and was just verified as part of the
archive — and the cross-check downgrades to a note. Downloaded assets stay
strict; only a source build of an older revision is allowed the fallback.

## 9. What this does not settle

- **No signing.** §6. The largest gap, and the one most likely to be read as
  covered.
- **No Linux verification on Linux.** The binaries are confirmed statically
  linked ELF by `file`, and the installer's Linux branches are exercised only by
  reading them: no Docker was available on the machine this was built on. The
  container recipes are in the verification list and remain unrun.
- **No service unit.** Installation stops at a binary on PATH. The server runs
  in the foreground with no `--fork`, no PID file and no log rotation, so a real
  deployment needs a supervisor; systemd and launchd recipes are unwritten.
  Deliberate for now — the server takes no config file, so a unit would bake
  every setting into `ExecStart` flags, and choosing those defaults is a
  different decision from choosing how bytes are downloaded.
- **No `LICENSE` in the repository.** Publishing binaries with no license terms
  is a decision, not an oversight to route around, and this review does not make
  it. `tools/release.sh` ships a `LICENSE` into each tarball the moment one
  exists, and should grow an assertion that one does before the first public
  release.
- **`getCmdLineOpts` still lies.** `src/commands.zig`'s `cmd_get_cmd_line_opts`
  returns hardcoded `dbpath: "multiforadb.log"` and `port: 27017` whatever was
  actually passed. Untouched here, and noted because a fresh install is exactly
  when someone first asks a server how it was started.
