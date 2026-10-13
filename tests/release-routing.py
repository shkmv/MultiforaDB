#!/usr/bin/env python3
"""Run the actual release script with isolated forge/compiler/signing doubles."""
import json
import os
from pathlib import Path
import subprocess
import tempfile


DOUBLE = r'''#!/usr/bin/env python3
import json, os
from pathlib import Path
import sys
name = Path(sys.argv[0]).name
args = sys.argv[1:]
with open(os.environ['RELEASE_EVENTS'], 'a') as events:
    events.write(json.dumps([name, args]) + '\n')
if name == 'git':
    if args == ['rev-parse', '--show-toplevel']:
        print(os.environ['RELEASE_ROOT'])
    elif args[:3] == ['rev-parse', '-q', '--verify']:
        sys.exit(1)
elif name == 'zig' and '--prefix' in args:
    output = Path(args[args.index('--prefix') + 1]) / 'bin/multiforadb'
    output.parent.mkdir(parents=True)
    output.write_text('#!/bin/sh\necho multiforadb fixture\n')
elif name == 'gpg':
    Path(args[args.index('--output') + 1]).write_text('signature routing fixture\n')
elif name == 'tea' and args[:2] == ['login', 'list']:
    print('https://git.codelab.vc')
elif name == 'curl' and '-d' in args:
    print('{"id":123}')
'''


def fixture(root, version):
    (root / 'src').mkdir()
    (root / 'build.zig.zon').write_text(f'.version = "{version}",\n')
    (root / 'src/commands.zig').write_text(f'pub const multifora_version = "{version}";\n')
    for name in ('LICENSE', 'README.md'):
        (root / name).write_text('routing fixture\n')
    binary_dir = root / 'bin'
    binary_dir.mkdir()
    implementation = binary_dir / 'double.py'
    implementation.write_text(DOUBLE)
    implementation.chmod(0o755)
    for name in ('git', 'zig', 'tea', 'curl', 'gpg'):
        (binary_dir / name).symlink_to(implementation)
    env = dict(os.environ, PATH=f"{binary_dir}:{os.environ['PATH']}",
               TMPDIR=str(root), RELEASE_ROOT=str(root),
               RELEASE_EVENTS=str(root / 'events'),
               MULTIFORADB_HOST='https://git.codelab.vc',
               MULTIFORADB_OWNER='dev', MULTIFORADB_REPO='MultiforaDB',
               MULTIFORADB_GPG_KEY='routing-fixture', GITEA_TOKEN='routing-fixture')
    env.pop('MULTIFORADB_MINISIGN_KEY', None)
    return env


def check(script, version, via, signed=True):
    with tempfile.TemporaryDirectory(prefix='multiforadb-release-routing-') as directory:
        root = Path(directory)
        env = fixture(root, version)
        if not signed:
            env.pop('MULTIFORADB_GPG_KEY')
            env.pop('MULTIFORADB_MINISIGN_KEY', None)
        notes = root / 'notes.md'
        notes.write_text('Beta migration and known limitations.\n')
        result = subprocess.run(['sh', str(script), version, '--via', via,
                                 '--notes-file', str(notes)],
                                env=env, capture_output=True, text=True)
        events = [json.loads(line) for line in (root / 'events').read_text().splitlines()]
        if not signed:
            assert result.returncode != 0, result.stdout
            assert 'refusing to publish unsigned' in result.stderr
            assert not any(name == 'git' and args[0] in ('tag', 'push')
                           for name, args in events)
            print('PASS no signing key: no tag or publication')
            return
        assert result.returncode == 0, result.stderr
        prerelease = '-' in version
        if via == 'tea':
            args = next(args for name, args in events
                        if name == 'tea' and args[:2] == ['releases', 'create'])
            assert ('--prerelease' in args) == prerelease, args
            assets = [args[i + 1] for i, arg in enumerate(args) if arg == '--asset']
            assert len(assets) == 6, assets
            assert Path(args[args.index('--note-file') + 1]).read_text() == notes.read_text()
        else:
            args = next(args for name, args in events if name == 'curl' and '-d' in args)
            request = args[args.index('-d') + 1]
            body = json.loads(Path(request[1:]).read_text())
            assert body['prerelease'] == prerelease, body
            assert body['tag_name'] == f'v{version}', body
            assert body['body'] == notes.read_text(), body
        print(f'PASS {version} via={via} prerelease={prerelease}')


def main():
    script = Path(__file__).resolve().parents[1] / 'tools/release.sh'
    for version in ('0.1.0-beta.1', '0.1.0-rc.2', '1.2.3'):
        for via in ('tea', 'api'):
            check(script, version, via)
    check(script, '0.1.0-beta.1', 'tea', signed=False)
    for version in ('1', '1.2', '01.2.3', '1.2.3-beta.0', '1.2.3-beta.01',
                    '1.2.3-beta', '1.2.3/unsafe', '1.2.3;unsafe',
                    '1.2.3\nunsafe', '1.2.3\n1.2.4'):
        result = subprocess.run(['sh', str(script), version],
                                capture_output=True, text=True)
        assert result.returncode != 0 and 'is not X.Y.Z' in result.stderr, result.stderr
    print('PASS malformed release versions refused')


if __name__ == '__main__':
    main()
