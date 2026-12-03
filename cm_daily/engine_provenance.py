"""Simulator build/resource rollouts are recorded, never version-only blockers."""
import datetime as dt
import json
import pathlib


def check_engine_compatibility(root, first, second, stage, failure_type=RuntimeError):
    for status in (first, second):
        if not all(isinstance(status.get(key), str) and status[key] for key in ('binary', 'resources')):
            raise failure_type('Missing simulator binary/resource provenance')
    if first['binary'] == second['binary'] and first['resources'] == second['resources']:
        return None
    path = pathlib.Path(root) / 'engine-changes.json'
    legacy = pathlib.Path(root) / 'resource-changes.json'
    prior = path if path.exists() else legacy
    records = json.loads(prior.read_text()) if prior.exists() else []
    change = {'stage': stage, 'binary': first['binary'],
              'fromBinary': first['binary'], 'toBinary': second['binary'],
              'fromResources': first['resources'], 'toResources': second['resources']}
    if not any(all(record.get(key) == value for key, value in change.items()) for record in records):
        records.append({**change, 'observedAt': dt.datetime.now(dt.UTC).isoformat(), 'blocking': False})
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix('.json.partial')
        temp.write_text(json.dumps(records, separators=(',', ':')) + '\n')
        temp.replace(path)
        print(json.dumps({'binaryChange': first['binary'] != second['binary'],
                          'resourceChange': first['resources'] != second['resources'],
                          'stage': stage, 'blocking': False}), flush=True)
    return change
