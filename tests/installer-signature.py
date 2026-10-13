#!/usr/bin/env python3
"""Exercise the installer's actual signature functions in an isolated keyring."""
import os
from pathlib import Path
import subprocess
import tempfile


def run(args, env):
    return subprocess.run(args, env=env, check=True, capture_output=True, text=True)


def main():
    source = (Path(__file__).resolve().parents[1] / "install.sh").read_text()
    start = source.index("verify_gpg_signature() {")
    end = source.index("\n# ---------------------------------------------------------------------------", start)
    with tempfile.TemporaryDirectory(prefix="multiforadb-signature-") as directory:
        root = Path(directory)
        keyring = root / "keyring"
        keyring.mkdir(mode=0o700)
        env = dict(os.environ, GNUPGHOME=str(keyring))
        env.pop("MULTIFORADB_SSH_PUBKEY", None)
        env.pop("MULTIFORADB_MINISIGN_PUBKEY", None)
        try:
            for name in ("expected", "other"):
                run(["gpg", "--batch", "--pinentry-mode", "loopback", "--passphrase", "",
                     "--quick-generate-key", f"{name} <{name}@invalid>",
                     "ed25519", "cert", "1d"], env)
            listing = run(["gpg", "--with-colons", "--list-keys"], env).stdout
            keys = [line.split(":")[9] for line in listing.splitlines()
                    if line.startswith("fpr:")]
            for key in keys:
                run(["gpg", "--batch", "--pinentry-mode", "loopback", "--passphrase", "",
                     "--quick-add-key", key, "ed25519", "sign", "1d"], env)
            manifest = root / "SHA256SUMS"
            original = "00  fixture.tar.gz\n"
            manifest.write_text(original)
            harness = root / "verify.sh"
            harness.write_text("set -eu\ndie() { echo \"$*\" >&2; exit 1; }\n"
                               "note() { :; }\ndownload() { cp \"$1\" \"$2\"; }\n"
                               + source[start:end] + '\nverify_signature "$1" "$2"\n')
            env["MULTIFORADB_GPG_KEY"] = keys[0]
            signatures = root / "signatures"
            signatures.mkdir()
            for signer, tamper, expected in ((keys[0], False, True),
                                             (keys[1], False, False),
                                             (keys[0], True, False)):
                manifest.write_text(original)
                run(["gpg", "--batch", "--yes", "--local-user", signer,
                     "--armor", "--detach-sign", "--output",
                     str(signatures / "SHA256SUMS.asc"), str(manifest)], env)
                if tamper:
                    manifest.write_text("11  fixture.tar.gz\n")
                result = subprocess.run(["sh", str(harness), str(signatures), str(root)],
                                        env=env, capture_output=True, text=True)
                assert (result.returncode == 0) == expected, result.stderr
                print(f"PASS signer={'expected' if signer == keys[0] else 'other'} "
                      f"tampered={tamper} accepted={expected}")
        finally:
            subprocess.run(["gpgconf", "--kill", "gpg-agent"], env=env, check=False)


if __name__ == "__main__":
    main()
