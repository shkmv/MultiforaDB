#!/usr/bin/env python3
"""Read-only inspection of one owned snapshot-scale run, in its PID namespace."""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import time


ROOT = Path(__file__).resolve().parents[1]
RUN_ROOT = ROOT / '.zig-cache' / 'snapshot-scale'


def process(pid, start_ticks=None, parent=None, threads=False):
    result = {'pid': pid}
    directory = Path('/proc') / str(pid)
    try:
        stat = (directory / 'stat').read_text().split(') ', 1)[1].split()
        result.update(state=stat[0], parent=int(stat[1]), startTicks=stat[19])
        if start_ticks is not None and stat[19] != str(start_ticks):
            return {**result, 'identity': 'start-time mismatch'}
        if parent is not None and int(stat[1]) != parent:
            return {**result, 'identity': 'parent mismatch'}
        ticks = os.sysconf('SC_CLK_TCK')
        result.update(identity='matched', cpuSeconds=(int(stat[11]) + int(stat[12])) / ticks)
        result['ageSeconds'] = float(Path('/proc/uptime').read_text().split()[0]) - \
            int(stat[19]) / ticks
        lines = (directory / 'io').read_text().splitlines()
        result['io'] = {name: int(value.strip()) for name, value in
                        (line.split(':', 1) for line in lines)}
        result['waitChannel'] = (directory / 'wchan').read_text().strip()
        if threads:
            tasks = list((directory / 'task').iterdir())
            if len(tasks) > 4096:
                raise ValueError('thread inventory bound exceeded')
            waits = Counter()
            for task in tasks:
                try:
                    waits[(task / 'wchan').read_text().strip()] += 1
                except FileNotFoundError:
                    continue
            result['threadWaitCounts'] = dict(waits)
        return result
    except FileNotFoundError:
        return {**result, 'state': 'missing or exited during inspection'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('report', type=Path)
    parser.add_argument('--full-phase', action='store_true')
    parser.add_argument('--threads', action='store_true')
    args = parser.parse_args()
    filename = args.report.resolve()
    if not filename.is_relative_to(RUN_ROOT):
        parser.error('report must belong to the project snapshot-scale directory')
    report = json.loads(filename.read_text())
    if not Path(report['fixture']).resolve().is_relative_to(RUN_ROOT):
        parser.error('fixture is not owned by this measurement harness')
    owner = process(report['pid'], start_ticks=report['processStartTicks'], threads=args.threads)
    sample = report['samples'][-1]
    phase = report['phases'][-1] if report['phases'] else {'name': 'opening'}
    if not args.full_phase:
        phase = {key: phase[key] for key in
                 ('name', 'started', 'completedRows', 'bsonBytes', 'elapsedMs', 'creation')
                 if key in phase}
    result = {'reportStatus': report['runStatus'], 'failure': report['failure'],
              'reportAgeSeconds': time.time() - sample['at'] / 1000,
              'phase': phase, 'peak': report['peakTotal'], 'harness': owner}
    # A stale report cannot authorize inspecting unrelated, reused child PIDs.
    if owner.get('identity') == 'matched' and owner.get('state') != 'Z':
        result['members'] = [process(member['process']['pid'], parent=report['pid'],
                                    threads=args.threads)
                             if member['process'].get('running') else {'running': False}
                             for member in sample['members']]
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
