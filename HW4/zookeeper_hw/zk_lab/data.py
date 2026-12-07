import csv
import hashlib
import json
import os
import tempfile
from collections import Counter
from pathlib import Path

from common import write_csv
from mapreduce import mapper, records

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
REFERENCE = ROOT / 'reference'


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix='.tmp-')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(value, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def load_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def prepare(source, target=DATA, chunk_size=20000):
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)
    manifest = {'source_sha256': sha256(source), 'rows': 0, 'parts': []}
    batch = []

    def save():
        name = f'part-{len(manifest["parts"]):02d}.csv'
        path = target / name
        with path.open('w', encoding='utf-8', newline='') as f:
            csv.writer(f).writerows(batch)
        manifest['parts'].append({'file': name, 'rows': len(batch), 'sha256': sha256(path)})

    with records(str(source)) as rows:
        for row in rows:
            batch.append((row['name'] or '', row['role'] or '', row['key_skills'] or ''))
            manifest['rows'] += 1
            if len(batch) == chunk_size:
                save()
                batch.clear()
    if batch:
        save()
    atomic_json(target / 'manifest.json', manifest)
    return manifest


def manifest(target=DATA):
    m = load_json(Path(target) / 'manifest.json')
    for part in m['parts']:
        if sha256(Path(target) / part['file']) != part['sha256']:
            raise ValueError(f'Checksum mismatch: {part["file"]}')
    if sum(p['rows'] for p in m['parts']) != m['rows']:
        raise ValueError('Manifest row count mismatch')
    return m


def empty_state():
    return {'next_part': 0, 'rows': 0, 'selected': 0, 'with_skills': 0,
            'max_skills': 0, 'pairs': Counter()}


def calculate_part(state, part, target=DATA):
    with (Path(target) / part['file']).open(encoding='utf-8', newline='') as f:
        rows = list(csv.reader(f))
    if len(rows) != part['rows']:
        raise ValueError('Part row count mismatch')
    counts, selected, with_skills, max_skills = mapper(rows)
    state['pairs'].update(counts[1])
    state['rows'] += len(rows)
    state['selected'] += selected
    state['with_skills'] += with_skills
    state['max_skills'] = max(state['max_skills'], max_skills)
    state['next_part'] += 1


def save_checkpoint(path, state, source_sha):
    payload = dict(state)
    payload['pairs'] = [[list(key), count] for key, count in sorted(state['pairs'].items())]
    payload['source_sha256'] = source_sha
    atomic_json(path, payload)
    return sha256(path)


def read_checkpoint(path, expected_sha, source_sha):
    if sha256(path) != expected_sha:
        raise ValueError('Checkpoint SHA256 mismatch')
    state = load_json(path)
    if state.pop('source_sha256') != source_sha:
        raise ValueError('Checkpoint belongs to another dataset')
    state['pairs'] = Counter({tuple(k): v for k, v in state['pairs']})
    return state


def read_pairs(path):
    with open(path, encoding='utf-8-sig', newline='') as f:
        return Counter({tuple(json.loads(r['skills'])): int(r['count']) for r in csv.DictReader(f)})


def summary(state):
    return {**{k: state[k] for k in ('rows', 'selected', 'with_skills', 'max_skills')},
            'unique_pairs': len(state['pairs']), 'pair_occurrences': sum(state['pairs'].values())}


def verify(state):
    ref = load_json(REFERENCE / 'summary.json')
    actual = summary(state)
    expected = {**{k: ref[k] for k in ('rows', 'selected', 'with_skills', 'max_skills')},
                'unique_pairs': ref['unique'][1], 'pair_occurrences': ref['occurrences'][1]}
    if actual != expected or state['pairs'] != read_pairs(REFERENCE / 'counts_2.csv'):
        raise AssertionError(f'Homework 3 mismatch: {actual} vs {expected}')
    return actual


def write_result(path, state):
    write_csv(path, ['skills', 'count'], [(json.dumps(k, ensure_ascii=False), v)
                                         for k, v in sorted(state['pairs'].items())])
    return sha256(path)
