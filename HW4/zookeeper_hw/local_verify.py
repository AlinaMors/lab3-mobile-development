"""Real computation and checkpoint roundtrip, independent of ZooKeeper."""
import json
import tempfile
import time
from pathlib import Path
from zk_lab.data import (ROOT, manifest, empty_state, calculate_part, save_checkpoint,
                         read_checkpoint, verify, atomic_json, write_result)


def main():
    started = time.monotonic()
    m = manifest()
    state = empty_state()
    for part in m['parts']:
        calculate_part(state, part)
    baseline = verify(state)
    with tempfile.TemporaryDirectory() as d:
        checkpoint = Path(d) / 'checkpoint.json'
        before = empty_state()
        for part in m['parts'][:3]:
            calculate_part(before, part)
        digest = save_checkpoint(checkpoint, before, m['source_sha256'])
        resumed = read_checkpoint(checkpoint, digest, m['source_sha256'])
        for part in m['parts'][resumed['next_part']:]:
            calculate_part(resumed, part)
        result = verify(resumed)
        if resumed != state:
            raise AssertionError('Resumed state differs from uninterrupted calculation')
    out = ROOT / 'reference' / 'local_verification.json'
    evidence = {'scope': 'local data and checkpoint; no ZooKeeper',
                'source_sha256': m['source_sha256'], 'parts': len(m['parts']),
                'checkpoint_next_part': before['next_part'], 'checkpoint_rows': before['rows'],
                'baseline': baseline, 'resumed': result, 'all_pairs_equal': True,
                'elapsed_seconds': round(time.monotonic() - started, 3)}
    atomic_json(out, evidence)
    write_result(ROOT / 'reference' / 'local_counts_2.csv', resumed)
    print(json.dumps(evidence, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
