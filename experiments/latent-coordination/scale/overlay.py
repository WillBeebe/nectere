"""Prepare a private build of the real manager. Never edit the runner in place."""
import json
import sys
from pathlib import Path

root, work = map(Path, sys.argv[1:3])
mode = sys.argv[3]
here = root / 'experiments/latent-coordination/scale'
swarm = root / 'internal/swarm'
files = {str(swarm / 'parkedscale_test.go'): str(here / 'swarm.gotxt')}
if mode in ('indexed', 'check'):
    filename = swarm / 'swarm_startup.go'
    source = filename.read_text()
    site = 'perConv := make(map[string]activeconv.SwarmMetaEntry, len(ls.aggregate.Members()))'
    call = 'HasPendingAction: ls.hasPendingActionLocked(mem),'
    if source.count(site) != 1 or source.count(call) != 1:
        raise RuntimeError('Runner changed. Check active conversation projection.')
    body = 'pending := ls.pendingInSnapshotLocked()\n'
    if mode == 'check':
        # Compare every member, including filtered ones, under the same lock.
        body += '''for _, mem := range ls.aggregate.Members() {
            if pending(mem) != ls.hasPendingActionLocked(mem) {
                panic("wake parity failed")
            }
        }
        '''
    source = source.replace(site, body + site).replace(call, 'HasPendingAction: pending(mem),')
    target = work / 'startup.go'
    target.write_text(source + '\n' + (here / 'pending.gotxt').read_text())
    files[str(filename)] = str(target)
elif mode != 'stock':
    raise ValueError('MODE must be stock, check or indexed')
(work / 'overlay.json').write_text(json.dumps({'Replace': files}))
