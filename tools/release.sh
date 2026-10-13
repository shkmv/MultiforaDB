#!/bin/sh
#
# Build MultiforaDB for every shipped target and publish a Gitea release.
#
#   tools/release.sh 0.1.0 [--dry-run] [--skip-tests] [--via tea|api]
#   tools/release.sh 0.1.0-beta.1 --notes-file docs/releases/v0.1.0-beta.1.md
#
# Zig cross-compiles the whole matrix from one host with no sysroot and no
# emulation, and build.zig.zon has no dependencies, so a release is four
# `zig build -Dtarget=...` invocations plus four uploads. That is why this is a
# local script rather than a CI workflow: it needs nothing but a Zig and a login.
#
# Windows is deliberately absent. src/pager.zig selects the `.mmap` backing for
# every non-wasm target and those arms call std.posix.mmap/munmap/msync, which do
# not exist there; the only alternative backing holds the whole database in one
# heap allocation and is documented as "not a deployment". A Win32
# MapViewOfFile arm is deferred work, recorded in PLAN §6.
#
# Two ways to authenticate, detected in this order:
#
#   tea  -- Gitea's own CLI, when `tea login list` has an entry for the host.
#           Preferred, because tea holds the credential: no token is passed to
#           this script, stored in the environment, or left in shell history.
#           One-time setup is `tea login add`.
#   api  -- GITEA_TOKEN in the environment, posted to /api/v1. The fallback for
#           a machine without tea, such as a CI runner.
#
# `--via` forces one of them instead of detecting. --dry-run needs neither.

set -eu

host=${MULTIFORADB_HOST:-https://git.codelab.vc}
owner=${MULTIFORADB_OWNER:-dev}
repo=${MULTIFORADB_REPO:-MultiforaDB}

# triple:os:arch -- os/arch are the spelling install.sh computes from `uname`,
# so the asset name it builds and the one written here are the same string.
# musl is named explicitly: the server module does not link libc, so these are
# static either way, and pinning the ABI keeps that from resting on a default.
targets='x86_64-linux-musl:linux:x86_64
aarch64-linux-musl:linux:aarch64
aarch64-macos:macos:aarch64
x86_64-macos:macos:x86_64'

die() { printf 'release: %s\n' "$*" >&2; exit 1; }
note() { printf '==> %s\n' "$*"; }

version=''
dry_run=0
skip_tests=0
sign=yes
publish_with=auto
prerelease=false
notes_file=''

while [ $# -gt 0 ]; do
    case $1 in
        --dry-run) dry_run=1 ;;
        --skip-tests) skip_tests=1 ;;
        --unsigned) sign=no ;;
        --notes-file)
            [ $# -ge 2 ] || die "--notes-file needs a path"
            notes_file=$2
            shift
            ;;
        --via)
            [ $# -ge 2 ] || die "--via needs a value (tea or api)"
            publish_with=$2
            case $publish_with in
                tea|api) ;;
                *) die "--via takes tea or api, not '$publish_with'" ;;
            esac
            shift
            ;;
        -h|--help)
            sed -n '3,24p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        -*) die "unknown option '$1'" ;;
        *)
            [ -z "$version" ] || die "version given twice ('$version' then '$1')"
            version=$1
            ;;
    esac
    shift
done

[ -n "$version" ] || die "usage: tools/release.sh <version> [--dry-run] [--skip-tests]"

# Limit release names to stable versions and numbered beta/rc candidates.
case $version in
    *[!0-9a-z.-]*|'')
        die "version '$version' is not X.Y.Z, X.Y.Z-beta.N or X.Y.Z-rc.N"
        ;;
esac
if ! printf '%s\n' "$version" | grep -Eq \
    '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(beta|rc)\.[1-9][0-9]*)?$'; then
    die "version '$version' is not X.Y.Z, X.Y.Z-beta.N or X.Y.Z-rc.N"
fi
case $version in
    *-beta.*|*-rc.*) prerelease=true ;;
esac
if [ -n "$notes_file" ]; then
    [ -f "$notes_file" ] || die "release notes file '$notes_file' is unavailable"
    notes_file="$(cd "$(dirname "$notes_file")" && pwd)/$(basename "$notes_file")"
fi

root=$(git rev-parse --show-toplevel) || die "not a git repository"
cd "$root"

# ---------------------------------------------------------------------------
# Gates. Everything that can refuse does so before the first build starts.
# ---------------------------------------------------------------------------

if [ -n "$(git status --porcelain)" ]; then
    die "working tree is dirty; commit or stash first (a release must be reproducible from a commit)"
fi

# The version lives in three places and nothing keeps them in step: the
# wire-facing constant, the package manifest, and the tag this script creates.
# The one moment they can diverge is here, so this is where it is caught.
zon_version=$(sed -n 's/^[[:space:]]*\.version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' \
    build.zig.zon | head -1)
src_version=$(sed -n 's/^pub const multifora_version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' \
    src/commands.zig | head -1)

[ -n "$zon_version" ] || die "could not read .version from build.zig.zon"
[ -n "$src_version" ] || die "could not read multifora_version from src/commands.zig"

if [ "$zon_version" != "$version" ] || [ "$src_version" != "$version" ]; then
    printf 'release: version disagreement -- nothing built.\n' >&2
    printf '  argument             %s\n' "$version" >&2
    printf '  build.zig.zon        %s\n' "$zon_version" >&2
    printf '  src/commands.zig     %s\n' "$src_version" >&2
    printf 'Update all three to the same value and re-run.\n' >&2
    exit 1
fi
note "version $version agrees across build.zig.zon, src/commands.zig and the argument"

# Publishing binaries with no license terms is not a thing to do by accident.
# This used to be a `[ -f LICENSE ] &&` further down that shipped the file when
# it happened to exist and said nothing when it did not, so the first releases
# went out with no terms at all. A gate rather than a conditional copy: the
# tarball either carries terms or it is not built.
[ -f LICENSE ] || die "no LICENSE in the repository; a release must carry terms"

# How to publish. `tea` is preferred when it has a login for this host, because
# then no token passes through the environment or this script at all -- tea holds
# its own credential. GITEA_TOKEN over the API is the fallback for a machine
# without tea, e.g. a CI runner.
publish_via=none
if [ "$publish_with" = tea ] || [ "$publish_with" = auto ]; then
    if command -v tea >/dev/null 2>&1 \
        && tea login list -o simple 2>/dev/null | grep -Fq "$host"; then
        publish_via=tea
    elif [ "$publish_with" = tea ]; then
        die "--via tea was asked for, but tea has no login for $host (run: tea login add)"
    fi
fi
if [ "$publish_via" = none ] && [ -n "${GITEA_TOKEN:-}" ]; then
    publish_via=api
fi

if [ "$dry_run" -eq 0 ]; then
    if [ "$publish_via" = none ]; then
        printf 'release: no way to authenticate to %s.\n\n' "$host" >&2
        printf '  Either give tea a login once, and nothing needs a token again:\n' >&2
        printf '    tea login add --name %s --url %s\n\n' "$owner" "$host" >&2
        printf '  or export a token for the API path:\n' >&2
        printf '    GITEA_TOKEN=... tools/release.sh %s\n\n' "$version" >&2
        printf '  Use --dry-run to build and hash without publishing.\n' >&2
        exit 1
    fi
    if git rev-parse -q --verify "refs/tags/v$version" >/dev/null; then
        die "tag v$version already exists; a published version is not rebuilt"
    fi
    note "publishing via $publish_via"
fi

if [ "$skip_tests" -eq 1 ]; then
    note "SKIPPING zig build test (--skip-tests)"
else
    note "zig build test"
    zig build test || die "the gate failed; nothing is published from a red tree"
fi

# ---------------------------------------------------------------------------
# Build the matrix and stage the assets.
# ---------------------------------------------------------------------------

stage=$(mktemp -d "${TMPDIR:-/tmp}/multiforadb-release.XXXXXX")
note "staging in $stage"

for entry in $targets; do
    triple=${entry%%:*}
    rest=${entry#*:}
    os=${rest%%:*}
    arch=${rest##*:}

    name="multiforadb-$version-$os-$arch"
    note "building $triple -> $name.tar.gz"

    # ReleaseFast is build.zig's default, passed explicitly so a published
    # artifact does not change if that default ever does.
    zig build -Dtarget="$triple" -Doptimize=fast --prefix "$stage/build/$triple" \
        || die "build failed for $triple"

    [ -f "$stage/build/$triple/bin/multiforadb" ] \
        || die "$triple produced no bin/multiforadb"

    # One directory prefix inside the tarball, so `tar xzf` never litters a CWD.
    mkdir -p "$stage/$name"
    cp "$stage/build/$triple/bin/multiforadb" "$stage/$name/multiforadb"
    chmod 755 "$stage/$name/multiforadb"
    cp README.md "$stage/$name/README.md"
    # Unconditional: the gate above refused to build without it.
    cp LICENSE "$stage/$name/LICENSE"

    ( cd "$stage" && tar czf "$name.tar.gz" "$name" && rm -rf "$name" )
done

rm -rf "$stage/build"

# SHA256SUMS over the tarballs, in the format `sha256sum -c` and
# `shasum -a 256 -c` both read.
note "SHA256SUMS"
( cd "$stage" && if command -v sha256sum >/dev/null 2>&1; then
      sha256sum ./*.tar.gz > SHA256SUMS
  else
      shasum -a 256 ./*.tar.gz > SHA256SUMS
  fi )
sed 's/^/    /' "$stage/SHA256SUMS"

# ---------------------------------------------------------------------------
# Sign SHA256SUMS.
#
# **A checksum is integrity, a signature is authenticity, and only the second
# survives a compromised forge.** SHA256SUMS is served by the same host as the
# tarballs, so anyone who can replace one can replace the other; that has been
# written in the README and in the distribution review since the first release
# and it stayed a gap. This closes it, with one deliberate property: an unsigned
# release is now a *choice somebody typed*, not a default nobody noticed.
#
# An explicit SSH key selects SSHSIG with a release-specific namespace.
# Otherwise prefer minisign, then GPG.
# ---------------------------------------------------------------------------
signed_with=none
if [ "$sign" = "yes" ]; then
    if [ -n "${MULTIFORADB_SSH_KEY:-}" ]; then
        command -v ssh-keygen >/dev/null 2>&1 || die "SSH signing requires ssh-keygen"
        note "signing SHA256SUMS with SSH key $MULTIFORADB_SSH_KEY"
        ssh-keygen -Y sign -f "$MULTIFORADB_SSH_KEY" -n multiforadb-release \
            "$stage/SHA256SUMS" || die "SSH signing failed; nothing is published"
        signed_with=ssh
    elif [ -n "${MULTIFORADB_MINISIGN_KEY:-}" ] && command -v minisign >/dev/null 2>&1; then
        note "signing SHA256SUMS with minisign"
        minisign -Sm "$stage/SHA256SUMS" -s "$MULTIFORADB_MINISIGN_KEY" \
            || die "minisign failed; nothing is published unsigned unless you pass --unsigned"
        signed_with=minisign
    elif [ -n "${MULTIFORADB_GPG_KEY:-}" ] && command -v gpg >/dev/null 2>&1; then
        note "signing SHA256SUMS with gpg key $MULTIFORADB_GPG_KEY"
        gpg --batch --yes --local-user "$MULTIFORADB_GPG_KEY" \
            --output "$stage/SHA256SUMS.asc" --armor --detach-sign "$stage/SHA256SUMS" \
            || die "gpg failed; nothing is published unsigned unless you pass --unsigned"
        signed_with=gpg
    else
        printf 'release: refusing to publish unsigned.\n' >&2
        printf '  A SHA256SUMS served by the same host as the tarballs detects a corrupted\n' >&2
        printf '  download and nothing else. To sign, set one of:\n' >&2
        printf '    MULTIFORADB_MINISIGN_KEY=/path/to/minisign.key   (with minisign installed)\n' >&2
        printf '    MULTIFORADB_GPG_KEY=<key id or email>            (with gpg installed)\n' >&2
        printf '    MULTIFORADB_SSH_KEY=/path/to/signing.key.pub    (with ssh-keygen/agent)\n' >&2
        printf '  Or pass --unsigned to publish without a signature on purpose.\n' >&2
        exit 1
    fi
    note "signed with $signed_with"
else
    note "WARNING: --unsigned; SHA256SUMS proves transfer integrity, not origin"
fi

if [ "$dry_run" -eq 1 ]; then
    note "--dry-run: built and hashed, nothing published"
    note "assets in $stage"
    exit 0
fi

# ---------------------------------------------------------------------------
# Publish: tag, create the release, upload the assets.
# ---------------------------------------------------------------------------

api="$host/api/v1/repos/$owner/$repo"

# The tag is pushed from here rather than left to Gitea, under either publish
# path: a tag created server-side points at whatever the default branch was at
# that moment, while this one is the commit that was actually built and gated,
# and the local repository ends up holding it too.
note "tagging v$version"
git tag -a "v$version" -m "v$version"
git push origin "v$version" || die "could not push tag v$version"

# Release notes. Written to a file so neither publish path has to escape it.
notes="$stage/RELEASE_NOTES.md"
{
    printf 'Install:\n\n'
    printf '```sh\ncurl -fsSL %s/%s/%s/raw/branch/main/install.sh | sh\n```\n\n' \
        "$host" "$owner" "$repo"
    printf 'Prebuilt for linux-x86_64, linux-aarch64 (static, musl), macos-arm64\n'
    printf 'and macos-x86_64. Verify a download against `SHA256SUMS`.\n\n'
    if [ "$signed_with" != none ]; then
        printf 'SHA256SUMS is signed (%s). Verifying the signature is what proves the\n' "$signed_with"
        printf 'release came from us; the checksums alone only prove the transfer was\n'
        printf 'not corrupted.\n\n'
    else
        printf '**This release is unsigned.** SHA256SUMS detects a corrupted download and\n'
        printf 'nothing more: it is served by the same host as the tarballs.\n\n'
    fi
    printf 'Windows has no build: the storage layer requires mmap. Use WSL2.\n'
} > "$notes"
if [ -n "$notes_file" ]; then
    cp "$notes_file" "$notes"
fi

note "creating release v$version"

if [ "$publish_via" = tea ]; then
    # tea holds its own credential, so nothing here handles a token. It attaches
    # to the tag just pushed and uploads every asset in one call.
    set -- --repo "$owner/$repo" --tag "v$version" --title "v$version" \
        --note-file "$notes"
    if [ "$prerelease" = true ]; then
        set -- "$@" --prerelease
    fi
    for asset in "$stage"/*.tar.gz "$stage/SHA256SUMS" \
        "$stage"/SHA256SUMS.minisig "$stage"/SHA256SUMS.asc "$stage"/SHA256SUMS.sig; do
        [ -f "$asset" ] || continue
        set -- "$@" --asset "$asset"
    done
    tea releases create "$@" \
        || die "tea could not create the release (the tag is pushed; delete it or attach to it by hand)"
else
    # The body is the only field carrying free text; escape it into one JSON
    # string literal.
    escaped_body=$(sed 's/\\/\\\\/g; s/"/\\"/g' "$notes" | awk '{printf "%s\\n", $0}')
    request="$stage/RELEASE_REQUEST.json"
    printf '{"tag_name":"v%s","name":"v%s","body":"%s","draft":false,"prerelease":%s}\n' \
        "$version" "$version" "$escaped_body" "$prerelease" > "$request"

    release_json=$(curl -fsS -X POST "$api/releases" \
        -H "Authorization: token $GITEA_TOKEN" \
        -H 'Content-Type: application/json' \
        -d "@$request") \
        || die "could not create the release (the tag was pushed; delete it or re-run against the existing release)"

    release_id=$(printf '%s' "$release_json" \
        | grep -o '"id"[[:space:]]*:[[:space:]]*[0-9]*' | head -1 \
        | sed 's/.*:[[:space:]]*//')
    [ -n "$release_id" ] || die "could not read the release id out of Gitea's reply"
    note "release id $release_id"

    for asset in "$stage"/*.tar.gz "$stage/SHA256SUMS" \
        "$stage"/SHA256SUMS.minisig "$stage"/SHA256SUMS.asc "$stage"/SHA256SUMS.sig; do
        [ -f "$asset" ] || continue
        base=$(basename "$asset")
        note "uploading $base"
        curl -fsS -X POST "$api/releases/$release_id/assets?name=$base" \
            -H "Authorization: token $GITEA_TOKEN" \
            -F "attachment=@$asset" >/dev/null \
            || die "upload of $base failed; the release exists -- remove the uploaded assets and re-run with --skip-tests"
    done
fi

note "published $host/$owner/$repo/releases/tag/v$version"
note "verify with: curl -fsSL $host/$owner/$repo/raw/branch/main/install.sh | sh"
