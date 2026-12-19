"""Review only canonical results from the current, owned qualification run."""
import hashlib
import json
import sys
from pathlib import Path

root, dry_path = map(Path, sys.argv[1:])
read = lambda p: json.loads(p.read_bytes())
dry = read(dry_path)
sha = 'da2c1f021c4f6d3dd959d6ceb7e129bb0a7c5fe512a1e4afd9830e690c8facc3'
harness = '96c378e1ee2299d1d61696fd025916ff507718a4d5eaec73ad4f38e5b3793b55'
assert dry['bundleSHA256'] == sha and dry['harnessSHA256'] == harness
assert hashlib.sha256((root / 'qualification-bundle.yaml').read_bytes()).hexdigest() == sha
admission = read(root / 'live-admission.json')
assert admission['qualificationBundleSHA256'] == sha and admission['freshOwnedHost'] is True
assert admission['scope'] == 'credential-free-qualification' and admission['consumption'] == 'one-shot'
assert (root / 'live-exit-code.txt').read_text().strip() == '0'
for f in ('containers.txt', 'volumes.txt', 'kube-contexts.txt'):
    assert (root / ('before-' + f)).read_bytes() == (root / ('after-' + f)).read_bytes() == b''
assert (root / 'before-networks.txt').read_bytes() == (root / 'after-networks.txt').read_bytes()
assert read(root / 'before-k3d.json') == read(root / 'after-k3d.json') == []
assert set((root / 'before-images.txt').read_text().splitlines()) <= set((root / 'after-images.txt').read_text().splitlines())
assert admission['daemonImage'] == dry['daemonImage']
config = 'sha256:fc329913fcad067b7cb4d3f2dd120813ba461ce4b6eaf201eb634d687e0b7f37'
manifest = 'sha256:28ddde98f8ca017d9212e6fdf2a318fc11df59c8eb2d9656160b9aa491b85ffd'
index = dry['daemonImage'].split('@')[1]


def check_preflight(record):
    assert record['ok'] is True and not record.get('findings') and record['bundleSHA256'] == sha
    assert record['candidateId'] == 'qual-v0271-a666ca6'
    assert record['lifecycle'] == {'phase': 'qualification', 'candidateNumbering': 'unnumbered'}
    image, = (i for i in record['resolvedImages'] if i['name'] == 'daemon')
    assert image['reference'] == dry['daemonImage'] and image['indexDigest'] == index
    amd, = (i for i in image['platforms'] if (i['os'], i['architecture']) == ('linux', 'amd64'))
    assert (amd['manifestDigest'], amd['configDigest']) == (manifest, config)


def check_image(record):
    assert record['resolutionStatus'] == 'completed' and record['platform'] == 'linux/amd64'
    assert record['imageOverride'] == dry['daemonImage'] and record['id'] in {index, manifest, config}
    assert record['provenance'] == dict(captureStatus='completed',
        source='https://github.com/MycelDB/mycel', revision='a666ca601a7bd49927bb557bd4fe5b9943310a5b',
        dirty='false', contextDigest='4868c0cd16499d2d6a91e0e2eb695d8809395749635e802c89f6692f9faa8364',
        buildCommand='docker-buildx-qualification-multiarch')


check_preflight(read(root / 'live-bundle-preflight.json'))
scenarios = {i['name']: i['canonicalSHA256'] for i in dry['scenarios']}
rows = {}
for f in root.glob('*/result.json'):
    table = f.parent
    result = read(f)
    name = result['scenarioName']
    assert name in scenarios and name not in rows and result['status'] == 'passed'
    assert result['runId'] == table.name and result['dryRun'] is False
    assert result['phases'] and all(p['status'] == 'passed' for p in result['phases'])
    assert (table / 'resolved-scenario.sha256').read_text().strip() == scenarios[name]
    assert read(table / 'harness-build.json')['executableSHA256'] == harness
    check_preflight(read(table / 'release/execution-bundle-preflight.json'))
    oracle = read(table / 'oracle/final-report.json')
    assert oracle['assertionsOk'] is True and not oracle.get('assertionsSkipped', False)
    assert oracle['unresolvedGraphCommits'] == 0 and type(oracle['unresolvedGraphCommits']) is int
    assert oracle['requiredAssertions']['requireNoUnresolvedGraphCommits'] is True
    assert oracle['requiredAssertions']['requireNoAcknowledgedGraphTransactionLoss'] is True
    if name.endswith('cluster-validation'):
        assert oracle['requiredAssertions']['requireConvergedCounts'] is True
        assert oracle['acknowledgedTransactions'] > 0
    assert oracle['liveChecks'] and all(check['ok'] is True for check in oracle['liveChecks'])
    assert read(table / 'oracle/cluster-report.json')['ok'] is True
    cleanup = read(table / 'environment/post-run-cleanup.json')
    assert cleanup['completed'] is True and cleanup['driverDeleteCompleted'] is True
    assert cleanup['retentionRequested'] is False
    assert cleanup['absenceCheck'] == dict(completed=True, supported=True, clusters=0, containers=0, volumes=0, networks=0)
    redaction = read(table / 'redaction-scan.json')
    assert redaction['ok'] is True and not redaction.get('findings')
    if name.startswith('compose-'):
        devices = [json.loads(line) for line in (table / 'environment/compose-images.jsonl').read_text().splitlines()]
        daemon = {item['service'] for item in devices if item.get('service') in {'myceld-a', 'myceld-b', 'myceld-c'}}
        assert daemon == {'myceld-a', 'myceld-b', 'myceld-c'}
        for item in devices:
            if item.get('service') in daemon:
                check_image(item)
    else:
        rec = read(table / 'environment/daemon-image.json')
        check_image(rec)
        assert rec['expectedInstances'] == rec['observedInstances'] == 3
        assert rec['runningImageIds'] == [rec['id']]
        if 'runningConfigDigests' in rec:
            assert rec['runningConfigDigests'] == [config]
    rows[name] = dict(name=name, runId=result['runId'], acknowledgedTransactions=oracle['acknowledgedTransactions'],
                      unresolvedGraphCommits=0, daemonProvenance=True, verifiedDeletion=True)
assert set(rows) == set(scenarios)
print(json.dumps(dict(state='QualificationPassed', qualificationBundleSHA256=sha,
    candidateNumbering='unnumbered', daemonImage=admission['daemonImage'], engineClean=True,
    scenarios=[rows[name] for name in scenarios]), indent=2))
