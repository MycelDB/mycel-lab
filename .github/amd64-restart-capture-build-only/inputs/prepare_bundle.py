#!/usr/bin/env python3
"""Assemble manifests and native-import transport for one deployment rehearsal."""
import argparse
import copy
import hashlib
import io
import json
import re
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
RUN = 'lab145rcap1'
PLATFORM = {'os': 'linux', 'architecture': 'amd64'}
REF_RE = re.compile(r'diag\.invalid/mycel/commit-capture@sha256:[0-9a-f]{64}')


def require(ok):
    if not ok:
        raise ValueError('rehearsal bundle validation failed')


def sha(body):
    return hashlib.sha256(body).hexdigest()


def json_bytes(doc):
    return (json.dumps(doc, indent=2, sort_keys=True) + '\n').encode('ascii')


def emit(path, body):
    with path.open('xb') as out:
        out.write(body)


def manifests(source, pin):
    require(source['metadata']['namespace'] == 'diag145-offline-only' and source['metadata']['name'] == 'myceld')
    require(pin['diagnosticOnly'] and pin['releaseAcceptance'] is False and source['spec']['replicas'] == 3)
    spec = copy.deepcopy(source['spec'])
    pod_spec = spec['template']['spec']
    app, = pod_spec['containers']
    prev_init, = pod_spec['initContainers']
    ref = app['image']
    require(REF_RE.fullmatch(ref) and ref.endswith('@' + pin['manifestDigest']) and ref == prev_init['image'])
    require(app['imagePullPolicy'] == prev_init['imagePullPolicy'] == 'Never')
    require([d['metadata']['name'] for d in spec['volumeClaimTemplates']] == ['data', 'commit-trace'])
    require(spec['persistentVolumeClaimRetentionPolicy'] == {'whenScaled': 'Retain', 'whenDeleted': 'Retain'})
    # This smoke isolates container/image/key/PVC lifecycle. It does not run
    # the RC1 actors, join a mesh, or approximate RC1 timing or Raft behavior.
    app.pop('envFrom')
    app['env'].append({'name': 'MYCELD_MODE', 'value': 'standalone'})
    app['command'] = ['myceld']
    app['readinessProbe'] = {'tcpSocket': {'port': 9091}, 'periodSeconds': 2}
    pod_spec['automountServiceAccountToken'] = False
    pod_spec['terminationGracePeriodSeconds'] = 30
    pod_spec['volumes'][0]['secret']['secretName'] = 'commit-trace-key'
    spec['volumeClaimTemplates'][0]['spec']['resources']['requests']['storage'] = '256Mi'
    spec['updateStrategy'] = {'type': 'RollingUpdate', 'rollingUpdate': {'partition': 3}}
    labels = {'app': 'myceld', 'diagnostic.myceldb.io/run': RUN}
    spec['selector']['matchLabels'] = labels
    spec['template']['metadata']['labels'] = labels
    ns = {'apiVersion': 'v1', 'kind': 'Namespace', 'metadata': {'name': RUN, 'labels': labels}}
    service = {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'namespace': RUN, 'name': 'myceld'},
               'spec': {'clusterIP': 'None', 'selector': labels, 'ports': [{'name': 'grpc', 'port': 9091}]}}
    sts = {'apiVersion': 'apps/v1', 'kind': 'StatefulSet', 'metadata': {'namespace': RUN, 'name': 'myceld', 'labels': labels}, 'spec': spec}
    collectors = []
    for slot in range(3):
        collectors.append({'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'namespace': RUN, 'name': f'capture-{slot}',
            'labels': {'diagnostic.myceldb.io/run': RUN}}, 'spec': {
                'restartPolicy': 'Never', 'automountServiceAccountToken': False,
                'containers': [{'name': 'capture', 'image': ref, 'imagePullPolicy': 'Never',
                                'command': ['/bin/sleep', '900'], 'volumeMounts': [
                                    {'name': 'trace', 'mountPath': '/read-trace', 'readOnly': True}]}],
                'volumes': [{'name': 'trace', 'persistentVolumeClaim': {
                    'claimName': f'commit-trace-myceld-{slot}', 'readOnly': True}}]}})
    return {'namespace.json': ns, 'daemon.json': {'apiVersion':'v1','kind':'List','items':[service, sts]},
            'collectors.json': {'apiVersion':'v1','kind':'List','items':collectors}}


def import_archive(path, pin):
    require(path.stat().st_size <= 64 * 1024 * 1024)
    original = path.read_bytes()
    require(sha(original) == pin['archiveSha256'])
    root = 'blobs/sha256/'
    blobs = {}
    with tarfile.open(fileobj=io.BytesIO(original), mode='r:') as source:
        for m in source:
            require(len(blobs) < 16 and m.isfile() and m.name not in blobs)
            blobs[m.name] = source.extractfile(m).read()
    def verified(digest):
        require(re.fullmatch(r'sha256:[a-f0-9]{64}', digest))
        body = blobs[root + digest[7:]]
        require(sha(body) == digest[7:])
        return body
    distribution = json.loads(verified(pin['indexDigest']))
    descriptor, = distribution['manifests']
    require(descriptor['digest'] == pin['manifestDigest'] and descriptor['platform'] == PLATFORM)
    mf = json.loads(verified(pin['manifestDigest']))
    config = verified(mf['config']['digest'])
    require(mf['config']['digest'] == pin['configDigest'] and json.loads(config)['config']['Labels']['io.myceldb.diagnostic.only'] == 'true')
    require(len(mf['layers']) == 6)
    ref = 'diag.invalid/mycel/commit-capture@' + pin['manifestDigest']
    # Only the outer transport index changes: give containerd an explicit
    # AMD64 manifest reference. The blobs are copied without rewriting.
    descriptor['annotations'] = {'io.containerd.image.name': ref, 'org.opencontainers.image.ref.name': ref}
    layout = {'schemaVersion':2, 'mediaType':'application/vnd.oci.image.index.v1+json', 'manifests':[descriptor]}
    files = {'index.json': json_bytes(layout), 'oci-layout': blobs['oci-layout']}
    for d in [pin['manifestDigest'], pin['configDigest'], *(entry['digest'] for entry in mf['layers'])]:
        files[root+d[7:]] = verified(d)
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode='w:', format=tarfile.USTAR_FORMAT) as target:
        for name, buf in sorted(files.items()):
            ent = tarfile.TarInfo(name)
            ent.mode, ent.size = 0o644, len(buf)
            target.addfile(ent, io.BytesIO(buf))
    return out.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-archive', type=Path, required=True)
    args = parser.parse_args()
    load = lambda p: json.loads((ROOT / p).read_bytes())
    pin = load('image-pin.json')
    for name, d in manifests(load('statefulset-source.json'), pin).items():
        emit(ROOT / name, json_bytes(d))
    emit(ROOT / 'native-import.oci.tar', import_archive(args.source_archive, pin))


if __name__ == '__main__':
    main()
