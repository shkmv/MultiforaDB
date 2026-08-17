#!/bin/sh
#
# Build MultiforaDB for every shipped target and publish a Gitea release.
#
#   tools/release.sh 0.1.0 [--dry-run] [--skip-tests]
#
# Zig cross-compiles the whole matrix from one host with no sysroot and no
# emulation, and build.zig.zon has no dependencies, so a release is four
# `zig build -Dtarget=...` invocations plus four uploads. That is why this is a
# local script rather than a CI workflow: it needs nothing but a Zig and a token.
#
# Windows is deliberately absent. src/pager.zig selects the `.mmap` backing for
# every non-wasm target and those arms call std.posix.mmap/munmap/msync, which do
# not exist there; the only alternative backing holds the whole database in one
# heap allocation and is documented as "not a deployment". A Win32
# MapViewOfFile arm is deferred work, recorded in PLAN §6.
#
# Publishing needs GITEA_TOKEN in the environment -- never a flag, so it stays
# out of shell history. --dry-run needs neither a token nor a tag.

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

while [ $# -gt 0 ]; do
    case $1 in
        --dry-run) dry_run=1 ;;
        --skip-tests) skip_tests=1 ;;
        -h|--help)
            sed -n '3,6p' "$0" | sed 's/^# \{0,1\}//'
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

# A version is what goes into an asset name, a tag and a URL. Reject anything
# that would need quoting in any of the three.
case $version in
    *[!0-9.]*|''|.*|*.) die "version '$version' is not X.Y.Z" ;;
esac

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

if [ "$dry_run" -eq 0 ]; then
    [ -n "${GITEA_TOKEN:-}" ] || die "GITEA_TOKEN is not set (use --dry-run to build without publishing)"
    if git rev-parse -q --verify "refs/tags/v$version" >/dev/null; then
        die "tag v$version already exists; a published version is not rebuilt"
    fi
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
    zig build -Dtarget="$triple" -Doptimize=ReleaseFast --prefix "$stage/build/$triple" \
        || die "build failed for $triple"

    [ -f "$stage/build/$triple/bin/multiforadb" ] \
        || die "$triple produced no bin/multiforadb"

    # One directory prefix inside the tarball, so `tar xzf` never litters a CWD.
    mkdir -p "$stage/$name"
    cp "$stage/build/$triple/bin/multiforadb" "$stage/$name/multiforadb"
    chmod 755 "$stage/$name/multiforadb"
    cp README.md "$stage/$name/README.md"
    # No LICENSE exists in the repo yet; ship it the moment one does rather
    # than needing a second edit here.
    [ -f LICENSE ] && cp LICENSE "$stage/$name/LICENSE"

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

if [ "$dry_run" -eq 1 ]; then
    note "--dry-run: built and hashed, nothing published"
    note "assets in $stage"
    exit 0
fi

# ---------------------------------------------------------------------------
# Publish: tag, create the release, upload the assets.
# ---------------------------------------------------------------------------

api="$host/api/v1/repos/$owner/$repo"

note "tagging v$version"
git tag -a "v$version" -m "v$version"
git push origin "v$version" || die "could not push tag v$version"

note "creating release v$version"
body=$(printf 'Install:\n\n```sh\ncurl -fsSL %s/%s/%s/raw/branch/main/install.sh | sh\n```\n' \
    "$host" "$owner" "$repo")
# The body is the only field carrying user text; build the JSON with a here-doc
# and keep newlines escaped so it stays one valid literal.
escaped_body=$(printf '%s' "$body" | sed 's/\\/\\\\/g; s/"/\\"/g' | awk '{printf "%s\\n", $0}')

release_json=$(curl -fsS -X POST "$api/releases" \
    -H "Authorization: token $GITEA_TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"tag_name\":\"v$version\",\"name\":\"v$version\",\"body\":\"$escaped_body\",\"draft\":false,\"prerelease\":false}") \
    || die "could not create the release (the tag was pushed; delete it or re-run against the existing release)"

release_id=$(printf '%s' "$release_json" \
    | grep -o '"id"[[:space:]]*:[[:space:]]*[0-9]*' | head -1 \
    | sed 's/.*:[[:space:]]*//')
[ -n "$release_id" ] || die "could not read the release id out of Gitea's reply"
note "release id $release_id"

for asset in "$stage"/*.tar.gz "$stage/SHA256SUMS"; do
    base=$(basename "$asset")
    note "uploading $base"
    curl -fsS -X POST "$api/releases/$release_id/assets?name=$base" \
        -H "Authorization: token $GITEA_TOKEN" \
        -F "attachment=@$asset" >/dev/null \
        || die "upload of $base failed; the release exists -- re-run with --skip-tests after removing the uploaded assets"
done

note "published $host/$owner/$repo/releases/tag/v$version"
note "verify with: curl -fsSL $host/$owner/$repo/raw/branch/main/install.sh | sh"
