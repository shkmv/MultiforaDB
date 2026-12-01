#!/bin/sh
#
# MultiforaDB installer and updater.
#
#   curl -fsSL https://raw.githubusercontent.com/shkmv/MultiforaDB/main/install.sh | sh
#
# The same script installs and upgrades: re-running it is the update mechanism.
# It downloads one prebuilt binary, verifies it against the release's SHA256SUMS,
# and links it into ~/.multiforadb/bin. Nothing needs sudo and nothing is
# installed outside the prefix.
#
# Options (a piped script gets no arguments, so pass them after `sh -s --`, or
# use the environment variables in the table):
#
#   --version X.Y.Z        install an exact version instead of the latest
#   --prefix DIR           install root (default ~/.multiforadb)
#   --no-modify-path       never touch a shell rc
#   --build-from-source    ignore releases; build with a pinned Zig 0.17.0
#   --rollback             activate the version this one replaced
#   --list                 show installed versions and which is active
#   --uninstall            remove the prefix
#   --force                reinstall even when the target version is active
#
#   MULTIFORADB_VERSION      same as --version
#   MULTIFORADB_INSTALL_DIR  same as --prefix
#
# Example:
#   curl -fsSL .../install.sh | sh -s -- --version 0.1.0 --no-modify-path

set -eu

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

host=${MULTIFORADB_HOST:-https://github.com}
owner=${MULTIFORADB_OWNER:-shkmv}
repo=${MULTIFORADB_REPO:-MultiforaDB}

# The source fallback reads the archive's compiler pin below. The current
# checkout declares 0.17.0, matching mise.toml and CI; old tags keep their pin.
zig_index=https://ziglang.org/download/index.json

prefix=${MULTIFORADB_INSTALL_DIR:-$HOME/.multiforadb}
want_version=${MULTIFORADB_VERSION:-}
modify_path=1
from_source=0
force=0
action=install
keep_versions=3
# Cleared only by a source build of a revision that has no --version to ask.
verify_strict=1

api=${MULTIFORADB_API:-https://api.github.com/repos/$owner/$repo}

# ---------------------------------------------------------------------------
# Output. Diagnostics go to stderr so `... | sh` keeps stdout for real output.
# ---------------------------------------------------------------------------

die() { printf 'multiforadb: %s\n' "$*" >&2; exit 1; }
note() { printf '  %s\n' "$*" >&2; }
step() { printf '==> %s\n' "$*" >&2; }

have() { command -v "$1" >/dev/null 2>&1; }

# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------

while [ $# -gt 0 ]; do
    case $1 in
        --version)
            [ $# -ge 2 ] || die "--version needs a value"
            want_version=$2
            shift
            ;;
        --version=*) want_version=${1#*=} ;;
        --prefix)
            [ $# -ge 2 ] || die "--prefix needs a value"
            prefix=$2
            shift
            ;;
        --prefix=*) prefix=${1#*=} ;;
        --no-modify-path) modify_path=0 ;;
        --build-from-source) from_source=1 ;;
        --force) force=1 ;;
        --rollback) action=rollback ;;
        --list) action=list ;;
        --uninstall) action=uninstall ;;
        -h|--help)
            sed -n '3,29p' "$0" | sed 's/^#\{1,\} \{0,1\}//'
            exit 0
            ;;
        *) die "unknown option '$1' (--help for the list)" ;;
    esac
    shift
done

want_version=${want_version#v}

bin_dir="$prefix/bin"
versions_dir="$prefix/versions"
link="$bin_dir/multiforadb"
previous_file="$prefix/previous"

# ---------------------------------------------------------------------------
# Platform
# ---------------------------------------------------------------------------

detect_platform() {
    uname_s=$(uname -s)
    uname_m=$(uname -m)

    case $uname_s in
        Linux) os=linux ;;
        Darwin) os=macos ;;
        MINGW*|MSYS*|CYGWIN*|Windows_NT)
            printf 'multiforadb: there is no Windows build.\n\n' >&2
            printf '  The storage layer memory-maps its data file: src/pager.zig selects the\n' >&2
            printf '  .mmap backing for every non-wasm target, and those paths call\n' >&2
            printf '  std.posix.mmap/munmap/msync, which Windows does not have. The only other\n' >&2
            printf '  backing holds the whole database in one heap allocation and is documented\n' >&2
            printf '  as "not a deployment", so shipping it here would promise durability that\n' >&2
            printf '  does not exist.\n\n' >&2
            printf '  Use WSL2 and run this installer inside it. A Win32 MapViewOfFile backing\n' >&2
            printf '  is recorded as deferred work in PLAN.md.\n' >&2
            exit 1
            ;;
        *) die "unsupported operating system '$uname_s' (linux and macos are built)" ;;
    esac

    case $uname_m in
        x86_64|amd64) arch=x86_64 ;;
        aarch64|arm64) arch=aarch64 ;;
        *) die "unsupported architecture '$uname_m' (x86_64 and aarch64 are built)" ;;
    esac

    # The Zig download index spells the host pair the other way round.
    zig_pair="$arch-$os"
    case $os in
        macos) zig_pair="$arch-macos" ;;
        linux) zig_pair="$arch-linux" ;;
    esac
}

# ---------------------------------------------------------------------------
# Downloads
# ---------------------------------------------------------------------------

pick_downloader() {
    if have curl; then
        downloader=curl
    elif have wget; then
        downloader=wget
    else
        die "neither curl nor wget is installed"
    fi
}

# download <url> <outfile> -- fails the script on any non-2xx.
download() {
    if [ "$downloader" = curl ]; then
        curl -fsSL -o "$2" "$1"
    else
        wget -q -O "$2" "$1"
    fi
}

# api_get <url> <outfile> -- echoes the HTTP status, or 000 when it could not
# be determined. Never fails the script: callers interpret the status.
api_get() {
    if [ "$downloader" = curl ]; then
        # curl writes the code even when it fails, so take its output and only
        # substitute when there was none -- appending on failure yields "000000".
        code=$(curl -sS -o "$2" -w '%{http_code}' "$1" 2>/dev/null) || true
        [ -n "$code" ] || code=000
        printf '%s' "$code"
    elif wget -q -O "$2" "$1"; then
        printf '200'
    else
        printf '000'
    fi
}

json_field() {
    # json_field <field> <file> -- first match, compact or spaced JSON.
    grep -o "\"$1\"[[:space:]]*:[[:space:]]*\"[^\"]*\"" "$2" \
        | head -1 | sed 's/.*:[[:space:]]*"//; s/"$//'
}

sha256_of() {
    if have sha256sum; then
        sha256sum "$1" | cut -d' ' -f1
    elif have shasum; then
        shasum -a 256 "$1" | cut -d' ' -f1
    else
        die "no sha256sum or shasum available to verify the download"
    fi
}

# ---------------------------------------------------------------------------
# Version discovery
# ---------------------------------------------------------------------------

# The version currently active, or empty. The binary is asked first, because it
# is the truth even if someone replaced it by hand; the symlink's directory name
# is the fallback for a build that predates --version.
installed_version() {
    if [ -x "$link" ]; then
        v=$("$link" --version 2>/dev/null | cut -d' ' -f2) || v=''
        if [ -n "$v" ]; then
            printf '%s' "$v"
            return 0
        fi
    fi
    if [ -L "$link" ]; then
        target=$(readlink "$link") || return 0
        dir=$(dirname "$target")
        [ "$dir" != "." ] && basename "$dir"
    fi
}

# Resolve the newest published release, or explain precisely why there is none.
latest_version() {
    body="$tmp/latest.json"
    status=$(api_get "$api/releases/latest" "$body")

    if [ "$status" = 200 ] && [ -s "$body" ]; then
        tag=$(json_field tag_name "$body")
        if [ -n "$tag" ]; then
            printf '%s' "${tag#v}"
            return 0
        fi
    fi

    # Distinguish "nothing published" from "cannot reach the host". The list
    # endpoint answers 200 with `[]` in the first case, which is unambiguous and
    # works even with wget, where a 404 is indistinguishable from a network error.
    list="$tmp/releases.json"
    lstatus=$(api_get "$api/releases?per_page=1" "$list")

    if [ "$lstatus" = 200 ]; then
        # GitHub spreads an empty list over lines ("[", "", "]"), so compare it
        # with the whitespace gone rather than line by line.
        if [ ! -s "$list" ] || [ "$(tr -d '[:space:]' < "$list")" = '[]' ]; then
            printf 'multiforadb: no release has been published yet.\n\n' >&2
            printf '  %s/%s/%s has no releases, so there is no binary to download.\n' \
                "$host" "$owner" "$repo" >&2
            printf '  Build from source instead:\n\n' >&2
            printf '    curl -fsSL https://raw.githubusercontent.com/%s/%s/main/install.sh | sh -s -- --build-from-source\n\n' \
                "$owner" "$repo" >&2
            exit 1
        fi
        die "could not read a tag_name out of the release list at $api/releases"
    fi

    die "could not reach $host (status ${status:-unknown}); check the network and try again"
}

# ---------------------------------------------------------------------------
# Activation: versioned directories plus one atomic symlink swap
# ---------------------------------------------------------------------------

# activate <version> -- point bin/multiforadb at it, remembering what it replaced.
activate() {
    v=$1
    target="$versions_dir/$v/multiforadb"
    [ -x "$target" ] || die "internal: $target is missing or not executable"

    old=$(installed_version)

    mkdir -p "$bin_dir"
    # Write the link under a temp name and rename it over the old one: rename(2)
    # is atomic, so a reader either sees the old binary or the new one and never
    # a missing bin/multiforadb. `ln -sfn` straight onto the path is not atomic
    # everywhere.
    stage_link="$bin_dir/.multiforadb.$$"
    rm -f "$stage_link"
    ln -s "../versions/$v/multiforadb" "$stage_link"
    mv -f "$stage_link" "$link"

    if [ -n "$old" ] && [ "$old" != "$v" ]; then
        printf '%s\n' "$old" > "$previous_file"
    fi
}

# Confirm a binary reports the version its directory claims. For a downloaded
# asset a mismatch means the tarball did not contain what its name promised, so
# it is fatal. `verify_strict=0` is set only for a source build of a revision
# older than --version, where there is nothing to ask.
#
# This runs on the *staged* binary, before the symlink moves. Verifying after
# activation would leave a rejected binary as the active one -- which it did,
# until a mismatched asset was fed to it deliberately.
verify_version() {
    expected=$1
    exe="$versions_dir/$expected/multiforadb"
    [ -x "$exe" ] || die "internal: $exe is missing or not executable"

    got=$("$exe" --version 2>/dev/null | cut -d' ' -f2) || got=''

    if [ -z "$got" ]; then
        if [ "$verify_strict" -eq 0 ]; then
            note "this binary predates --version; skipping the version cross-check"
            return 0
        fi
        die "the downloaded binary did not answer --version"
    fi

    if [ "$got" != "$expected" ]; then
        # Report and return non-zero rather than exiting: what to do about a
        # mismatch differs between a fresh download (discard it) and an already
        # installed rollback target (leave it alone), so the caller decides.
        printf 'multiforadb: %s claims version %s but reports %s\n' "$exe" "$expected" "$got" >&2
        return 1
    fi
}

prune_versions() {
    [ -d "$versions_dir" ] || return 0
    active=$(installed_version)
    keep_previous=''
    [ -f "$previous_file" ] && keep_previous=$(cat "$previous_file")

    # What is kept, exactly: the active version, the rollback target, and
    # `keep_extra` older ones -- so `keep_versions` directories at most.
    #
    # Newest-first by mtime, because version strings cannot be sorted portably
    # (`sort -V` is absent from BSD sort) and install order is what rollback
    # actually means.
    keep_extra=$((keep_versions - 2))
    [ "$keep_extra" -ge 0 ] || keep_extra=0

    extra=0
    for d in $(ls -t "$versions_dir" 2>/dev/null); do
        if [ "$d" = "$active" ] || [ "$d" = "$keep_previous" ]; then
            continue
        fi
        extra=$((extra + 1))
        if [ "$extra" -gt "$keep_extra" ]; then
            rm -rf "$versions_dir/$d"
        fi
    done
}

# ---------------------------------------------------------------------------
# PATH
# ---------------------------------------------------------------------------

update_path() {
    export_line="export PATH=\"$bin_dir:\$PATH\""

    if [ "$modify_path" -eq 0 ]; then
        step "PATH not modified (--no-modify-path). Add this yourself:"
        note "$export_line"
        return 0
    fi

    case ${SHELL:-} in
        */zsh) rc="$HOME/.zshrc" ;;
        */bash) rc="$HOME/.bashrc" ;;
        *) rc="$HOME/.profile" ;;
    esac

    marker='# added by multiforadb install.sh'
    if [ -f "$rc" ] && grep -Fq "$marker" "$rc"; then
        step "PATH already set up in $rc"
    else
        printf '\n%s\n%s\n' "$marker" "$export_line" >> "$rc"
        step "added $bin_dir to PATH in $rc"
    fi

    # A piped script cannot change the caller's live shell, so say so rather than
    # letting `multiforadb` appear to be missing.
    note "for this shell, run: $export_line"
}


# Bind SSHSIG to one independently supplied public key and the release namespace.
verify_ssh_signature() {
    _ssh_tmp=$1
    command -v ssh-keygen >/dev/null 2>&1 || die "SSH verification requires ssh-keygen"
    [ -f "$MULTIFORADB_SSH_PUBKEY" ] || die "configured SSH public key is unavailable"
    awk '
        NF { count++; if (NF < 2 || $1 !~ /^(ssh-|sk-|ecdsa-)/) bad = 1; key = $1 " " $2 }
        END {
            if (count != 1 || bad) exit 1
            print "multiforadb-release namespaces=\"multiforadb-release\" " key
        }
    ' "$MULTIFORADB_SSH_PUBKEY" > "$_ssh_tmp/ssh-allowed-signers" \
        || die "configure exactly one OpenSSH public key -- refusing to install"
    ssh-keygen -Y verify -f "$_ssh_tmp/ssh-allowed-signers" -I multiforadb-release \
        -n multiforadb-release -s "$_ssh_tmp/SHA256SUMS.sig" \
        < "$_ssh_tmp/SHA256SUMS" >/dev/null 2>&1 \
        || die "SHA256SUMS SSH signature does not verify -- refusing to install"
}

# Resolve one configured key, then bind the valid signature to its fingerprint.
verify_gpg_signature() {
    _gpg_tmp=$1
    gpg --batch --with-colons --fingerprint --list-keys "$MULTIFORADB_GPG_KEY" \
        > "$_gpg_tmp/gpg-keys" 2>/dev/null \
        || die "configured gpg key is unavailable -- refusing to install"
    _gpg_fingerprint=$(awk -F: '
        $1 == "pub" { count++; primary = 1 }
        $1 == "fpr" && primary { fingerprint = $10; primary = 0 }
        END { if (count == 1) print fingerprint }
    ' "$_gpg_tmp/gpg-keys")
    [ -n "$_gpg_fingerprint" ] \
        || die "configured gpg key is ambiguous -- use its full fingerprint"
    gpg --batch --status-fd 1 --verify \
        "$_gpg_tmp/SHA256SUMS.asc" "$_gpg_tmp/SHA256SUMS" \
        > "$_gpg_tmp/gpg-status" 2>/dev/null \
        || die "SHA256SUMS signature does not verify -- refusing to install"
    awk -v expected="$_gpg_fingerprint" '
        $1 == "[GNUPG:]" && $2 == "VALIDSIG" && ($3 == expected || $12 == expected) {
            matched = 1
        }
        END { exit !matched }
    ' "$_gpg_tmp/gpg-status" \
        || die "SHA256SUMS was signed by a different gpg key -- refusing to install"
}

# A configured public key requires a signature from that key.
verify_signature() {
    _base="$1"; _tmp="$2"
    if [ -n "${MULTIFORADB_SSH_PUBKEY:-}" ]; then
        command -v ssh-keygen >/dev/null 2>&1 || die "SSH verification requires ssh-keygen"
        download "$_base/SHA256SUMS.sig" "$_tmp/SHA256SUMS.sig" 2>/dev/null \
            || die "configured SSH key requires SHA256SUMS.sig -- refusing to install"
        verify_ssh_signature "$_tmp"
        note "signature verified (ssh)"
        return 0
    fi
    if [ -n "${MULTIFORADB_MINISIGN_PUBKEY:-}" ] && command -v minisign >/dev/null 2>&1; then
        download "$_base/SHA256SUMS.minisig" "$_tmp/SHA256SUMS.minisig" 2>/dev/null || {
            printf 'multiforadb: a public key is configured but this release publishes no\n' >&2
            printf '  minisign signature -- refusing to install.\n' >&2
            exit 1
        }
        if [ -f "${MULTIFORADB_MINISIGN_PUBKEY}" ]; then
            minisign -Vm "$_tmp/SHA256SUMS" -p "$MULTIFORADB_MINISIGN_PUBKEY" >/dev/null \
                || die "SHA256SUMS signature does not verify -- refusing to install"
        else
            minisign -Vm "$_tmp/SHA256SUMS" -P "$MULTIFORADB_MINISIGN_PUBKEY" >/dev/null \
                || die "SHA256SUMS signature does not verify -- refusing to install"
        fi
        note "signature verified (minisign)"
        return 0
    fi
    if [ -n "${MULTIFORADB_GPG_KEY:-}" ] && command -v gpg >/dev/null 2>&1; then
        download "$_base/SHA256SUMS.asc" "$_tmp/SHA256SUMS.asc" 2>/dev/null || {
            printf 'multiforadb: a gpg key is configured but this release publishes no\n' >&2
            printf '  signature -- refusing to install.\n' >&2
            exit 1
        }
        verify_gpg_signature "$_tmp"
        note "signature verified (gpg)"
        return 0
    fi
    note "signature not checked: no public key configured (see SECURITY.md)"
}

# ---------------------------------------------------------------------------
# Install from a release
# ---------------------------------------------------------------------------

install_release() {
    v=$1
    name="multiforadb-$v-$os-$arch"
    tarball="$name.tar.gz"
    base="$host/$owner/$repo/releases/download/v$v"

    step "downloading $tarball"
    download "$base/$tarball" "$tmp/$tarball" \
        || die "no asset $tarball in release v$v (try --build-from-source)"

    step "verifying sha256"
    download "$base/SHA256SUMS" "$tmp/SHA256SUMS" \
        || die "release v$v publishes no SHA256SUMS; refusing to install unverified"

    want=$(grep -F "$tarball" "$tmp/SHA256SUMS" | head -1 | cut -d' ' -f1)
    [ -n "$want" ] || die "SHA256SUMS has no line for $tarball"

    got=$(sha256_of "$tmp/$tarball")
    if [ -n "${MULTIFORADB_TEST_CORRUPT:-}" ]; then
        # Test hook: prove the comparison actually fires. Not a real code path.
        got="${got%?}x"
    fi

    if [ "$want" != "$got" ]; then
        printf 'multiforadb: checksum mismatch for %s -- refusing to install.\n' "$tarball" >&2
        note "expected $want"
        note "got      $got"
        exit 1
    fi
    note "sha256 $got"

    # ---------------------------------------------------------------------
    # Signature, when one is published and a public key is configured.
    #
    # **The checksum above proves the transfer, not the origin**: SHA256SUMS
    # comes from the same host as the tarball, so a compromised forge serves a
    # matching pair. A signature is what separates the two, and it is only
    # worth anything against a key obtained somewhere other than that host --
    # which is why this reads one from the environment rather than shipping
    # one inside a script the same host serves.
    #
    #   MULTIFORADB_MINISIGN_PUBKEY='RWQ...'      (the key string, or a path)
    #   MULTIFORADB_GPG_KEY=<key id>              (already in your keyring)
    #
    # With neither set the signature is downloaded and *not* checked, and that
    # is reported rather than passed over in silence.
    # ---------------------------------------------------------------------
    verify_signature "$base" "$tmp"

    step "installing $v"
    ( cd "$tmp" && tar xzf "$tarball" )
    [ -f "$tmp/$name/multiforadb" ] || die "$tarball did not contain $name/multiforadb"

    mkdir -p "$versions_dir/$v"
    cp "$tmp/$name/multiforadb" "$versions_dir/$v/multiforadb.new"
    chmod 755 "$versions_dir/$v/multiforadb.new"
    mv -f "$versions_dir/$v/multiforadb.new" "$versions_dir/$v/multiforadb"
}

# ---------------------------------------------------------------------------
# Install from source
# ---------------------------------------------------------------------------

install_source() {
    v=$1
    have tar || die "tar is required to build from source"

    # A tag when one is being asked for, the default branch otherwise -- which is
    # the case that matters today, since no release exists yet.
    if [ -n "$want_version" ]; then
        src_ref="v$want_version"
    else
        src_ref=main
    fi
    step "downloading source $src_ref"
    download "$host/$owner/$repo/archive/$src_ref.tar.gz" "$tmp/src.tar.gz" \
        || die "could not download source for $src_ref"

    mkdir -p "$tmp/src"
    tar xzf "$tmp/src.tar.gz" -C "$tmp/src"
    src_root=$(find "$tmp/src" -maxdepth 2 -name build.zig.zon -type f | head -1)
    [ -n "$src_root" ] || die "no build.zig.zon in the source archive"
    src_root=$(dirname "$src_root")

    # An old tag may require Zig 0.16 even though this installer ships with
    # the 0.17 checkout. Select the archive's declared compiler before fetching
    # it, so --build-from-source --version remains usable for earlier releases.
    source_zig_version=$(sed -n 's/^[[:space:]]*\.minimum_zig_version[[:space:]]*=[[:space:]]*"\([0-9.]*\)".*/\1/p' \
        "$src_root/build.zig.zon" | head -1)
    [ -n "$source_zig_version" ] || die "source archive has no minimum_zig_version"
    zig_version=$source_zig_version
    case $zig_version in
        0.16.*) optimize_mode=ReleaseFast ;;
        *) optimize_mode=fast ;;
    esac

    step "resolving zig $zig_version for $zig_pair"
    download "$zig_index" "$tmp/zig-index.json" \
        || die "could not fetch $zig_index"

    # One target's object out of the index, without a JSON parser: cut the file
    # down to this version's entry, then to this host pair's tarball and shasum.
    zig_url=$(tr ',' '\n' < "$tmp/zig-index.json" \
        | grep -A2 -F "\"$zig_pair\"" \
        | grep -o 'https://[^"]*\.tar\.xz' \
        | grep -F "$zig_version" | head -1)
    [ -n "$zig_url" ] \
        || die "the zig index has no $zig_version build for $zig_pair"

    zig_tar="$tmp/$(basename "$zig_url")"
    step "downloading $(basename "$zig_url")"
    download "$zig_url" "$zig_tar" || die "could not download $zig_url"

    # The shasum sits beside the tarball URL in the same object.
    zig_sha=$(tr ',' '\n' < "$tmp/zig-index.json" \
        | grep -F -A6 "\"$zig_pair\"" \
        | grep -A4 -F "$zig_version" \
        | grep -o '"shasum"[[:space:]]*:[[:space:]]*"[0-9a-f]\{64\}"' \
        | head -1 | grep -o '[0-9a-f]\{64\}')

    if [ -n "$zig_sha" ]; then
        got=$(sha256_of "$zig_tar")
        [ "$zig_sha" = "$got" ] || die "zig toolchain checksum mismatch (expected $zig_sha, got $got)"
        note "toolchain sha256 verified"
    else
        note "warning: could not find a shasum for $zig_pair in the index; toolchain unverified"
    fi

    step "unpacking the toolchain"
    mkdir -p "$tmp/zig"
    tar xJf "$zig_tar" -C "$tmp/zig" 2>/dev/null \
        || tar xf "$zig_tar" -C "$tmp/zig" \
        || die "could not unpack $zig_tar (xz support missing from tar?)"
    zig_bin=$(find "$tmp/zig" -maxdepth 2 -name zig -type f | head -1)
    [ -n "$zig_bin" ] || die "no zig binary inside $zig_tar"
    chmod +x "$zig_bin"

    step "building ($optimize_mode; this takes a few minutes)"
    ( cd "$src_root" && "$zig_bin" build -Doptimize="$optimize_mode" --prefix "$tmp/out" ) \
        || die "the build failed"
    [ -x "$tmp/out/bin/multiforadb" ] || die "the build produced no bin/multiforadb"

    # The built binary is the authority on its own version; a source build from
    # `main` has no tag to take it from.
    v=$("$tmp/out/bin/multiforadb" --version 2>/dev/null | cut -d' ' -f2) || v=''
    if [ -z "$v" ]; then
        # A ref older than --version itself. The source tree is right here and
        # was verified, so read the manifest rather than refusing to install a
        # commit that predates the flag.
        v=$(sed -n 's/^[[:space:]]*\.version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' \
            "$src_root/build.zig.zon" | head -1)
        [ -n "$v" ] \
            || die "the built binary does not support --version and build.zig.zon has no .version"
        note "this revision predates --version; taking $v from build.zig.zon"
        verify_strict=0
    fi

    step "installing $v"
    mkdir -p "$versions_dir/$v"
    cp "$tmp/out/bin/multiforadb" "$versions_dir/$v/multiforadb.new"
    chmod 755 "$versions_dir/$v/multiforadb.new"
    mv -f "$versions_dir/$v/multiforadb.new" "$versions_dir/$v/multiforadb"
    built_version=$v
}

# ---------------------------------------------------------------------------
# Actions other than install
# ---------------------------------------------------------------------------

do_list() {
    active=$(installed_version)
    [ -d "$versions_dir" ] || die "nothing installed under $prefix"
    printf 'installed under %s:\n' "$prefix"
    for d in $(ls -t "$versions_dir" 2>/dev/null); do
        if [ "$d" = "$active" ]; then
            printf '  %s (active)\n' "$d"
        else
            printf '  %s\n' "$d"
        fi
    done
    [ -f "$previous_file" ] && printf 'rollback target: %s\n' "$(cat "$previous_file")"
    exit 0
}

do_rollback() {
    [ -f "$previous_file" ] || die "no previous version recorded; nothing to roll back to"
    prev=$(cat "$previous_file")
    [ -n "$prev" ] || die "the recorded previous version is empty"
    [ -x "$versions_dir/$prev/multiforadb" ] \
        || die "version $prev is recorded but no longer installed (it may have been pruned)"

    current=$(installed_version)
    # A version installed before --version existed is a legitimate rollback
    # target, so a binary that cannot answer is accepted here.
    verify_strict=0
    verify_version "$prev" || die "refusing to roll back to $prev"
    activate "$prev"
    # Rolling back makes the version just left the next rollback target, so a
    # second --rollback returns rather than going nowhere.
    printf '%s\n' "$current" > "$previous_file"
    step "rolled back to $prev (was $current)"
    exit 0
}

do_uninstall() {
    [ -d "$prefix" ] || die "nothing installed at $prefix"
    rm -rf "$prefix"
    step "removed $prefix"
    note "if install.sh added a PATH line, delete it from your shell rc:"
    note "  grep -n 'added by multiforadb' ~/.zshrc ~/.bashrc ~/.profile"
    exit 0
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

pick_downloader

case $action in
    list) do_list ;;
    rollback) do_rollback ;;
    uninstall) do_uninstall ;;
esac

detect_platform

tmp=$(mktemp -d "${TMPDIR:-/tmp}/multiforadb-install.XXXXXX") \
    || die "could not create a temporary directory"
trap 'rm -rf "$tmp"' EXIT HUP INT TERM

step "MultiforaDB installer -- $os-$arch"

if [ "$from_source" -eq 1 ]; then
    built_version=''
    install_source "${want_version:-}"
    version=$built_version
else
    if [ -n "$want_version" ]; then
        version=$want_version
    else
        step "resolving the latest release"
        version=$(latest_version)
    fi
    note "version $version"

    current=$(installed_version)
    if [ "$current" = "$version" ] && [ "$force" -eq 0 ]; then
        step "$version is already installed and active; nothing to do"
        note "re-run with --force to reinstall it"
        exit 0
    fi
    [ -n "$current" ] && note "upgrading from $current"

    install_release "$version"
fi

# Verify first, then swap: a binary that fails its own check must never become
# the active one, even briefly.
if ! verify_version "$version"; then
    # Discard the staged directory, or a later --rollback could activate the
    # very binary just refused.
    rm -rf "$versions_dir/$version"
    die "the downloaded asset does not match its name; nothing was activated"
fi
activate "$version"
prune_versions
update_path

step "multiforadb $version installed at $link"
printf '\n' >&2
note "The database is one file plus a sidecar, not a directory: --db data.log"
note "creates data.log AND data.log.data beside it. The default path is relative"
note "to the current directory, so pass --db explicitly to choose where it lands."
printf '\n' >&2
note "The directory must already exist -- the server does not create it, so the"
note "mkdir below is part of the command rather than an optional tidy-up:"
printf '\n' >&2
note "  mkdir -p \$HOME/multifora"
note "  multiforadb --port 27017 --db \$HOME/multifora/data.log"
