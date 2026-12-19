import hashlib
import json
import re
import sys
from pathlib import Path

root, expected_index = map(Path, sys.argv[1:])
expected = json.loads(expected_index.read_bytes())
read = lambda path: json.loads(path.read_bytes())
sha = hashlib.sha256((root / 'qualification-bundle.yaml').read_bytes()).hexdigest()
ref = 'docker.io/myceldb/mycel@' + expected['indexDigest']
lab = '1aa19002ec0ff35abd596b18f8b615742a54b028'
daemon = 'a666ca601a7bd49927bb557bd4fe5b9943310a5b'
cases = [
    'compose-cluster-validation', 'compose-cluster-repository-backup',
    'k3d-cluster-validation', 'k3d-system-backup-restore',
    'k3d-cluster-repository-restore',
]

def assert_preflight(pre):
    assert pre['ok'] is True and not pre.get('findings') and pre['bundleSHA256'] == sha
    assert pre['candidateId'] == 'qual-v0271-a666ca6'
    assert pre['lifecycle']['phase'] == 'qualification'
    assert pre['lifecycle']['candidateNumbering'] == 'unnumbered'
    assert pre['approval']['requiredScopes'] == ['credential-free-qualification']
    assert pre['approval']['consumption'] == 'one-shot'
    assert pre['approval']['externalApprovalId'].startswith('v0271-live-review:dry-run-')
    images = {i['name']: i for i in pre['resolvedImages']}
    assert set(images) == {'daemon', 'minio', 'minio-mc'}
    image = images['daemon']
    assert image['reference'] == ref and image['indexDigest'] == expected['indexDigest']
    assert set(image['sideManifests']) == set(expected['provenanceManifests'].values())
    assert len(image['platforms']) == 2
    for entry in image['platforms']:
        assert entry['os'] == 'linux'
        platform = expected['platforms'][entry['architecture']]
        assert (entry['manifestDigest'], entry['configDigest']) == (platform['manifestDigest'], platform['configDigest'])
        labels = entry['labels']
        assert labels['org.opencontainers.image.revision'] == daemon and labels['io.myceldb.source.dirty'] == 'false'
        assert labels['io.myceldb.build.context-digest'] == '4868c0cd16499d2d6a91e0e2eb695d8809395749635e802c89f6692f9faa8364'
    assert images['minio']['indexDigest'] == 'sha256:f33b406adb70891f722e0465ec085056b036f8f5494e4eff33317a9612cf24ff'
    assert images['minio-mc']['indexDigest'] == 'sha256:9646d8b5d019fd20e8f4e1d782b29a56581d51c5a367e7c43156c0faac1a69f0'

assert (root / 'engine-before.txt').read_bytes() == (root / 'engine-after.txt').read_bytes()
assert (root / 'sources.txt').read_text().splitlines() == [
    f'mycel-lab {lab} 3ddbc4c2b9c62e0fa44555db49dec4e7a9d78445',
    f'mycel {daemon} ca51bc4f7cc789af124c7227e8988e24608a137a',
    'mycel-api d11381b2524e63979a0dacb6bce637327b55d2d9 c4f1d4615f02b5fdb77a9d2fd7817b6bfbf57bcc',
]
harness_sha, harness_name = (root / 'harness.sha256').read_text().split()
assert harness_name == 'mycel-lab' and re.fullmatch('[0-9a-f]{64}', harness_sha)
seen = {}
canonical_hashes = {}
for file in root.glob('*/result.json'):
    result = read(file)
    case = result['scenarioName']
    assert case not in seen and result['runId'] == file.parent.name
    assert result['dryRun'] is True and result['status'] == 'passed'
    assert result['phases'] and all(p['status'] == 'passed' for p in result['phases'])
    assert read(file.parent / 'environment/state.json')['driver'] == 'dry-run'
    assert_preflight(read(file.parent / 'release/execution-bundle-preflight.json'))
    bundle = read(file.parent / 'release/execution-bundle.json')
    sources = {s['name']: s for s in bundle['sources']}
    assert set(sources) == {'lab', 'daemon'}
    assert (sources['lab']['revision'], sources['lab']['dirty']) == (lab, False)
    assert (sources['daemon']['revision'], sources['daemon']['dirty']) == (daemon, False)
    assert bundle['harness']['executableSHA256'] == harness_sha and bundle['harness']['modified'] is False
    tools = {tool['name']: tool for tool in bundle['tools']}
    assert set(tools) == {'git', 'docker', 'docker-buildx', 'docker-compose', 'k3d', 'kubectl'}
    assert all(re.fullmatch('[0-9a-f]{64}', tool[key]) for tool in tools.values()
               for key in ('executableSHA256', 'versionOutputSHA256'))
    bindings = bundle['scenarios']
    assert [s['name'] for s in bindings] == cases
    assert all(s['daemonImage'] == ref and re.fullmatch('[0-9a-f]{64}', s['resolvedScenarioSHA256']) for s in bindings)
    assert re.fullmatch('[0-9a-f]{64}', (file.parent / 'resolved-scenario.sha256').read_text().strip())
    hashes = {s['name']: s['resolvedScenarioSHA256'] for s in bindings}
    assert not canonical_hashes or canonical_hashes == hashes
    canonical_hashes = hashes
    seen[case] = result['runId']
assert set(seen) == set(cases)
print(json.dumps({'state': 'DryRunPassed', 'liveApproved': False, 'liveExecuted': False, 'bundleSHA256': sha,
                  'candidateNumbering': 'unnumbered', 'daemonImage': ref,
                  'harnessSHA256': harness_sha, 'engineInventoryUnchanged': True,
                  'scenarios': [{'name': c, 'runId': seen[c], 'canonicalSHA256': canonical_hashes[c]} for c in cases]}, indent=2))
