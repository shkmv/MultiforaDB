# Distribution design review: how the database is installed and updated

Every milestone row was closed and there was still no way to install the
database. The only documented path was `git clone` + `zig build`, which requires
a new user to install a pinned toolchain before running a database. This review
covers `install.sh`, `tools/release.sh`, and the one flag they needed.

It is shorter than the milestone reviews because the engine is untouched. The
change is one new CLI flag, two shell scripts, and a decision about where files
are hosted. It needs a review because four assumptions about the infrastructure
were wrong. Three of them were wrong in the same way: the obvious guess assumed
GitHub or GitLab, and the actual forge is neither.

---

## 1. Four things measured before anything was written

**The forge is Gitea 1.25.5, not GitLab.** The remote is
`git@git.codelab.vc:dev/MultiforaDB.git`. It is SSH-only, so nothing in the
repository records which forge runs on that host, and the hostname suggests
GitLab. Every GitLab URL shape is wrong here:

| | GitLab (guessed) | Gitea (actual) |
|---|---|---|
| API | `/api/v4/projects/:id/releases` | `/api/v1/repos/dev/MultiforaDB/releases` |
| raw file | `/-/raw/main/install.sh` | `/dev/MultiforaDB/raw/branch/main/install.sh` |
| asset | `/-/releases/:tag/downloads/:name` | `/dev/MultiforaDB/releases/download/:tag/:name` |

The GitLab-shaped raw URL returns 404 on this host. A `curl | sh` one-liner is a
URL in a README that nobody re-checks, so the URLs were taken from the live host.

**Historical observation; rechecked 2026-10-12:** the repository is now private.
Its authenticated API reports `private: true`, and anonymous API requests return
404. The public installer requires an accessible release channel before public
distribution. The current git remote uses HTTPS; the SSH URL above records the
original setup. Repository visibility was not changed as part of this work.

**At the original measurement the repository was public and anonymously
readable over HTTPS.** `visibility: "public"`, `has_releases: true`. The
releases API, the raw-file path and the source archive each returned 200 with no
credentials. The conventional design depends on this. A private repository would
have required a token in `install.sh`, and an install one-liner cannot carry a
token.

**`/releases/latest` returns 404 when no release exists.** That was the state at
the time: `/releases` was `[]` and `/tags` was `[]`. A 404 from a release API
looks the same as a mistyped URL or a renamed repository, and a bare "404" does
not help a user who has just pasted a command. The installer therefore
disambiguates it. On any failure from `/releases/latest`, it requests
`/releases?limit=1`, which returns **200 with `[]`** when nothing is published.
An empty list is unambiguous, and unlike a status code it also works with
`wget`, which cannot report one. Only then does the installer say "no release
has been published yet" and suggest `--build-from-source`. Any other failure is
reported as unreachable, with the status.

**The binary could not report its own version.** There was no `--version`.
`multifora_version` was printed only after `Engine.open` returned
(`src/main.zig`). An updater that cannot ask what is installed can only
reinstall every time, so re-running the one-liner could never be idempotent.
Hence the flag.

---

## 2. `--version`, and why it is answered before the engine opens

```zig
if (opts.version) {
    try std.Io.File.writeStreamingAll(.stdout(), init.io, version_line);
    return;
}
```

The check runs before `Engine.open`. `Engine.open` creates the log and its
`.data` sidecar if they are missing. Handling `--version` after it would make
`multiforadb --version` leave two files in the current directory, one of them
17 MB for a default invocation. The verification recipe therefore runs `ls` in
an empty directory, in addition to checking the output.

`version_line` is a comptime concatenation, not a `bufPrint`, because the
version is a comptime constant. There is no buffer to size and no format call
that can fail, so the output has no error path.

Its format is a contract, stated in `AGENTS.md` and in a comment above the
constant: `install.sh` reads field 2. Appending a build date or a target triple
to that line would break upgrade detection without any error, and such a change
looks harmless in a diff.

It reports `mongo.commands.multifora_version`, the same constant `buildInfo`
puts on the wire, so the flag and the server always report the same version.

## 3. The version lives in three places, and the release gate is where they meet

`src/commands.zig`'s `multifora_version` is wire-facing. `build.zig.zon`'s
`.version` is the package manifest. A release adds a third, the git tag. Nothing
keeps them in sync.

Deriving the constant from `build.zig.zon` through `addOptions` would remove
this class of bug, and it was not done. It would turn a wire-facing compile-time
literal into a build option, and that option would have to be passed through the
`capi` and `wasm` modules as well. The three values can only diverge at a
release, so `tools/release.sh` refuses to build unless all three agree, and
prints all three. This gives the same safety with three lines of `sed` and keeps
the constant a literal. It is recorded here so the alternative is not reopened
without this context.

## 4. Prebuilt binaries, and a local release script instead of CI

Zig cross-compiles the whole matrix from one host with no sysroot and no
emulation, and `build.zig.zon` has **no dependencies**, so a release is four
`zig build -Dtarget=...` invocations. Measured on the development Mac:

| target | binary | tarball |
|---|---|---|
| `x86_64-linux-musl` | 11.5 MB, static ELF | 3.3 MB |
| `aarch64-linux-musl` | 12.1 MB, static ELF | 3.3 MB |
| `aarch64-macos` | 2.0 MB, Mach-O | 876 KB |
| `x86_64-macos` | 2.2 MB, Mach-O | 956 KB |

musl is named explicitly even though the server module does not link libc, so
the binaries are static either way. Pinning the ABI means this does not depend
on a default. The Linux binaries are five times larger than the macOS ones
because they carry debug info inline, while Mach-O keeps it in a separate dSYM.
It is kept: when a database panics, a symbolised trace is worth 9 MB.

`has_actions: true` says Gitea Actions is enabled on the repository. Whether a
*runner* is registered on this instance is not visible through the API and could
not be verified. A local script needs only Zig and a token, so it works now. A
later `.gitea/workflows/` job would run the same script, not replace it.

Publishing has two paths, detected in order and selectable with `--via`.

**`tea`, Gitea's own CLI, is preferred, because then no credential passes
through this system.** `tea` keeps its own login. The script passes no token,
reads no token from the environment, and leaves none in shell history. It runs
`tea releases create --tag ... --asset ...`, and the credential stays inside
`tea`. Detection checks that `tea login list -o simple` contains the host, so a
`tea` that is installed but not logged in falls through to the next path instead
of failing at the upload.

**`GITEA_TOKEN` over `/api/v1` is the fallback**, for a machine without `tea`,
such as a CI runner. It is read from the environment and never taken as a flag,
so it stays out of shell history there too. If neither is available, the script
refuses before building anything and prints both fixes.

On both paths the script pushes the tag itself. Both `tea releases create` and
the API will create a missing tag on the server, but such a tag points at
whatever the default branch held at that moment. The pushed tag points at the
commit that was built and gated, and the local repository also has it.

## 5. Verify before you swap

The installer keeps versions side by side and activates one with a symlink:

```
~/.multiforadb/
  bin/multiforadb        -> ../versions/0.1.0/multiforadb
  versions/0.1.0/multiforadb
  versions/0.0.1/multiforadb    kept, so --rollback is a link move
```

The link is written under a temporary name and moved into place with `mv -f`.
`rename(2)` is atomic, and `ln -sfn` onto an existing path is not atomic on
every system. A reader sees the old binary or the new one, never a missing
`bin/multiforadb`.

**Verification ran after activation in the first version. This was a bug,
found by giving the installer a deliberately mislabelled asset.** The first
version activated the new symlink and *then* checked that the binary matched the
version it claimed. A tarball named `0.2.0` containing a `0.1.0` binary was
refused with a correct message, but was already the active install. The check
now runs on the staged binary in `versions/<v>/` before the link moves. On
failure the staged directory is deleted, because otherwise a later `--rollback`
could activate the binary that was just refused.

This can happen in practice: a failed `tools/release.sh` run produces a
mislabelled asset.

The same distinction decides where the mismatch policy lives. `verify_version`
reports and returns non-zero instead of exiting, because callers need different
outcomes. A fresh download is discarded. An already-installed rollback target is
left alone. A version installed before `--version` existed is a valid rollback
target, so there a missing answer is reported, not treated as a failure.

Rollback records what it replaced, so a second `--rollback` goes back to the
version the first one replaced. Pruning keeps three versions and orders them by mtime, not by
version string. `sort -V` is missing from BSD sort, and rollback means install
order.

## 6. Integrity, not authenticity

`install.sh` verifies a download against the `SHA256SUMS` published with the
release, and refuses to install if the release has none. This detects a
corrupted or truncated transfer. It is **not** a signature. The checksums come
from the same host as the tarballs, so a compromised forge can serve both.
Signing with `minisign` or a detached GPG signature is the fix and is deferred.

The README says this too, because users tend to read a checksum in an installer
as more protection than it gives.

A `MULTIFORADB_TEST_CORRUPT` hook corrupts the computed digest. The recipe uses
it to prove the comparison *fails* on a bad digest, not only that a good
download passes. It was run: the installer refuses and leaves the previously
active version linked.

## 7. Windows is refused (amendment A6 applied to a build target)

`src/pager.zig:90` selects the `.mmap` backing for every non-wasm target, and
those branches call `std.posix.mmap`, `munmap` and `msync`. Windows has none of
them, so `-Dtarget=x86_64-windows` does not compile. This is not a packaging
gap.

The `.buffer` backing already exists, but it is not a substitute, and that file
explains why: one heap allocation replaces the mapping, and "It is not a
deployment... nothing about `.buffer` is a durability guarantee." Shipping it as
the Windows build would advertise a tens-of-GB database that is limited by RAM
and survives no crash. A6 forbids answering with a non-working substitute.

So:

- `install.sh` refuses on `MINGW*|MSYS*|CYGWIN*` and prints the reason instead
  of a 404;
- `install.ps1` refuses with an explanation and points to WSL2;
- a Win32 `CreateFileMapping`/`MapViewOfFile` backing is recorded as deferred in
  PLAN §6.

That backing is storage work with crash-recovery consequences, and by D8 it
needs its own review before anything relies on it. The server's `std.Io`
networking path on Windows is also unverified, so the pager is not the only
unknown.

## 8. The source fallback, and the bootstrapping case it exposed

Toolchain update, 2026-10-12: the installer now pins Zig **0.17.0**, matching
`mise.toml`, CI, and Docker, and builds with `-Doptimize=fast`. The account
below records the original 0.16 implementation and its verification.
The source archive is fetched first and its compiler pin is read before
downloading Zig, so older tags still use 0.16 and `ReleaseFast`.

With no release published (the state at the time) or with `--build-from-source`,
the installer fetches Zig **0.16.0** from `ziglang.org/download/index.json`,
verifies it against the `shasum` the index publishes per target, fetches the
source archive, and builds `ReleaseFast`. The toolchain is pinned instead of
taken from PATH because AGENTS.md pins it and 0.16 is a breaking release. A
system `zig` 0.15 would fail with errors that look like source problems.

Running it found a bootstrapping case. Building from `main` produced a binary
with **no `--version`**, because this change is what adds the flag. An
installer that requires the flag cannot install any revision older than itself.
So when a built binary cannot answer, the installer falls back to `.version`
from the source tree's `build.zig.zon`, which is present and was verified as
part of the archive, and the cross-check becomes a note. Downloaded assets are
still checked strictly. Only a source build of an older revision gets the
fallback.

## 9. What this does not settle

- **No signing.** See §6. This is the largest gap, and the one most likely to be
  mistaken for covered.
- **No Linux verification on Linux.** `file` confirms the binaries are
  statically linked ELF. The installer's Linux branches were only reviewed by
  reading them, because no Docker was available on the build machine. The
  container recipes are in the verification list and have not been run.
- **No service unit.** Installation stops at a binary on PATH. The server runs
  in the foreground with no `--fork`, no PID file and no log rotation, so a real
  deployment needs a supervisor. systemd and launchd recipes are not written.
  This is deliberate for now: the server takes no config file, so a unit would
  put every setting into `ExecStart` flags, and choosing those defaults is a
  separate decision from how binaries are downloaded.
- **No `LICENSE` in the repository.** Publishing binaries without license terms
  is a decision, and this review does not make it. `tools/release.sh` adds a
  `LICENSE` to each tarball as soon as one exists, and should get an assertion
  that one exists before the first public release.
- **`getCmdLineOpts` reports wrong values.** `src/commands.zig`'s
  `cmd_get_cmd_line_opts` returns hardcoded `dbpath: "multiforadb.log"` and
  `port: 27017` regardless of what was passed. Not changed here. It is noted
  because a fresh install is when someone is most likely to ask a server how it
  was started.
