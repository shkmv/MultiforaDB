#!/usr/bin/env python3
"""Exercise SSH signature verification with disposable keys and actual tools."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


def run(args):
    return subprocess.run(args, check=True, capture_output=True, text=True)


def check(harness, signatures, root, env, expected, label):
    result = subprocess.run(['sh', str(harness), str(signatures), str(root)],
                            env=env, capture_output=True, text=True)
    assert (result.returncode == 0) == expected, (label, result.stderr)
    print(f'PASS {label}: accepted={expected}')
    return result


def main():
    source = (Path(__file__).resolve().parents[1] / 'install.sh').read_text()
    start = source.index('verify_ssh_signature() {')
    end = source.index('\n# ---------------------------------------------------------------------------', start)
    with tempfile.TemporaryDirectory(prefix='multiforadb-ssh-signature-') as directory:
        root = Path(directory)
        keys = [root / name for name in ('expected', 'other')]
        for key in keys:
            run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f', str(key)])
        env = dict(os.environ, MULTIFORADB_SSH_PUBKEY=str(keys[0]) + '.pub')
        env.pop('MULTIFORADB_GPG_KEY', None)
        env.pop('MULTIFORADB_MINISIGN_PUBKEY', None)
        harness = root / 'verify.sh'
        harness.write_text('set -eu\ndie() { echo "$*" >&2; exit 1; }\n'
                           'note() { :; }\ndownload() { cp "$1" "$2"; }\n'
                           + source[start:end] + '\nverify_signature "$1" "$2"\n')
        manifest = root / 'SHA256SUMS'
        original = '00  fixture.tar.gz\n'
        signatures = root / 'signatures'
        signatures.mkdir()
        for signer, namespace, tamper, expected in (
                (keys[0], 'multiforadb-release', False, True),
                (keys[1], 'multiforadb-release', False, False),
                (keys[0], 'git', False, False),
                (keys[0], 'multiforadb-release', True, False)):
            manifest.write_text(original)
            (root / 'SHA256SUMS.sig').unlink(missing_ok=True)
            run(['ssh-keygen', '-Y', 'sign', '-f', str(signer), '-n', namespace, str(manifest)])
            shutil.move(root / 'SHA256SUMS.sig', signatures / 'SHA256SUMS.sig')
            if tamper:
                manifest.write_text('11  fixture.tar.gz\n')
            check(harness, signatures, root, env, expected,
                  f'signer={signer.name} namespace={namespace} tamper={tamper}')
        manifest.write_text(original)
        (signatures / 'SHA256SUMS.sig').unlink()
        check(harness, signatures, root, env, False, 'missing signature')
        run(['ssh-keygen', '-Y', 'sign', '-f', str(keys[0]), '-n',
             'multiforadb-release', str(manifest)])
        shutil.move(root / 'SHA256SUMS.sig', signatures / 'SHA256SUMS.sig')
        multiple = root / 'multiple.pub'
        multiple.write_text(''.join(Path(str(key) + '.pub').read_text() for key in keys))
        check(harness, signatures, root, dict(env, MULTIFORADB_SSH_PUBKEY=str(multiple)),
              False, 'ambiguous public key file')
        empty_path = root / 'empty-path'
        empty_path.mkdir()
        # Use an absolute shell so the only missing verifier is ssh-keygen.
        result = subprocess.run([shutil.which('sh'), str(harness), str(signatures), str(root)],
                                env=dict(env, PATH=str(empty_path)),
                                capture_output=True, text=True)
        assert result.returncode != 0 and 'requires ssh-keygen' in result.stderr, result.stderr
        print('PASS unavailable verifier: refused, no checksum-only fallback')


if __name__ == '__main__':
    main()
