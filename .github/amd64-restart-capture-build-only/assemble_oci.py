#!/usr/bin/env python3
"""Build or verify a diagnostic-only OCI archive without Docker or network I/O."""
import argparse
import copy
import gzip
import hashlib
import io
import json
import os
import re
import stat
import struct
import sys
import tarfile
from pathlib import Path

INDEX = 'application/vnd.oci.image.index.v1+json'
MANIFEST = 'application/vnd.oci.image.manifest.v1+json'
CONFIG = 'application/vnd.oci.image.config.v1+json'
LAYER = 'application/vnd.oci.image.layer.v1.tar+gzip'
BASE_ARCHIVE_SHA = '1bd5fa792027731f5caa0d775eb88d0ac14fb7586d433567fd87a1f793ac7b54'
BASE_INDEX = 'sha256:870cf59f3fefd461b26d4af682ee364a496f8612ddee9756c1e9adef2bb0b1e8'
BASE_AMD64 = 'sha256:132ec91bb7fecf4e95f82e8a29d361acf102d1d547aca74e8a0a6f82405eaba6'
BASE_CONFIG = 'sha256:69fa2ed4f5ceda6f900aadf17bddf1d9907d5fa5949fc124c9bb55cff4fa247e'
NAME = 'diag.invalid/mycel/commit-capture:lab-145-amd64'
DAEMON_PATH = 'usr/local/bin/myceld'
STRICT_ENV = 'MYCEL_COMMIT_DIAGNOSTIC_REQUIRE_CAPTURE=1'
LIMIT = 96 * 1024 * 1024
HEX = re.compile('[a-f0-9]{64}')


def require(ok, label):
    if not ok:
        raise ValueError(label)


def sha(body):
    return hashlib.sha256(body).hexdigest()


def digest(body):
    return 'sha256:' + sha(body)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode('ascii')


def blob_path(dg):
    require(isinstance(dg, str) and dg.startswith('sha256:') and HEX.fullmatch(dg[7:]), 'invalid content digest')
    return 'blobs/sha256/' + dg[7:]


def descriptor(media, body, **extensions):
    return {'mediaType': media, 'digest': digest(body), 'size': len(body), **extensions}


def read_tar(data):
    files = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode='r:') as t:
        names = set()
        for m in t:
            require(len(names) < 64 and m.name not in names, 'duplicate or oversized OCI member inventory')
            require(m.isdir() or m.isfile(), 'unexpected OCI archive member type')
            require(m.name in ('index.json', 'oci-layout', 'blobs', 'blobs/sha256') or re.fullmatch(r'blobs/sha256/[a-f0-9]{64}', m.name), 'unexpected OCI archive member name')
            names.add(m.name)
            if m.isfile():
                require(0 <= m.size <= LIMIT, 'unexpected OCI member length')
                with t.extractfile(m) as f:
                    files[m.name] = f.read()
    return files


def get_blob(files, desc, media, expected=None):
    require(desc['mediaType'] == media and (expected is None or desc['digest'] == expected), 'descriptor pin does not match')
    body = files[blob_path(desc['digest'])]
    require(len(body) == desc['size'] and digest(body) == desc['digest'], 'OCI blob verification failed')
    return body


def gunzip_checked(layer, expected_diff_id):
    with gzip.GzipFile(fileobj=io.BytesIO(layer)) as f:
        data = f.read(LIMIT + 1)
    require(len(data) <= LIMIT and digest(data) == expected_diff_id, 'layer diff ID verification failed')
    return data


def load_base(data):
    require(sha(data) == BASE_ARCHIVE_SHA, 'base archive SHA-256 does not match')
    files = read_tar(data)
    layout = json.loads(files['index.json'])
    require(len(layout['manifests']) == 1, 'base layout root is not unique')
    get_blob(files, layout['manifests'][0], INDEX, BASE_INDEX)
    return load_base_objects(files)


def load_base_objects(files):
    """Validate the immutable AMD64 closure, with or without the archived tar envelope."""
    index_bytes = files[blob_path(BASE_INDEX)]
    require(digest(index_bytes) == BASE_INDEX, 'base index bytes changed')
    index = json.loads(index_bytes)
    require(index['mediaType'] == INDEX and index['schemaVersion'] == 2, 'not the pinned OCI index')
    amd = [x for x in index['manifests'] if x.get('platform') == {'architecture':'amd64', 'os':'linux'}]
    require(len(amd) == 1, 'unexpected base native platforms')
    manifest = json.loads(get_blob(files, amd[0], MANIFEST, BASE_AMD64))
    config = json.loads(get_blob(files, manifest['config'], CONFIG, BASE_CONFIG))
    require((config['os'], config['architecture']) == ('linux','amd64') and config['config']['Entrypoint'] == ['myceld'], 'unexpected base config')
    require(len(manifest['layers']) == len(config['rootfs']['diff_ids']) == 5, 'unexpected base layer count')
    for layer, diff in zip(manifest['layers'], config['rootfs']['diff_ids']):  # equal lengths checked above
        gunzip_checked(get_blob(files, layer, LAYER), diff)
    return files, manifest, config


def tar_bytes(files):
    """Create deterministic USTAR with explicit named uid/gid/mode."""
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode='w:', format=tarfile.USTAR_FORMAT) as t:
        for name, (body, mode) in sorted(files.items()):
            m = tarfile.TarInfo(name)
            m.mode, m.size, m.uid, m.gid, m.mtime = mode, len(body), 0, 0, 0
            t.addfile(m, io.BytesIO(body))
    return out.getvalue()


def verify_static_elf(body):
    require(64 <= len(body) <= LIMIT and body[:7] == b'\x7fELF\x02\x01\x01', 'daemon payload is not ELF64 little-endian')
    typ, machine = struct.unpack_from('<HH', body, 16)
    phoff, = struct.unpack_from('<Q', body, 32)
    entsize, count = struct.unpack_from('<HH', body, 54)
    require(typ == 2 and machine == 62 and entsize == 56 and 0 < count <= 64 and phoff + entsize * count <= len(body), 'daemon payload is not a Linux AMD64 executable')
    headers = [struct.unpack_from('<I', body, phoff + i * entsize)[0] for i in range(count)]
    require(1 in headers and 3 not in headers, 'daemon payload requires a dynamic interpreter')


def derived_config(base, raw_layer, binary, overlay_sha):
    out = copy.deepcopy(base)
    env = out['config']['Env']
    require(not any(x.split('=',1)[0] == STRICT_ENV.split('=',1)[0] for x in env), 'base has unexpected capture configuration')
    env.append(STRICT_ENV)
    labels = out['config']['Labels']
    labels.pop('org.opencontainers.image.revision', None)
    labels.pop('io.myceldb.build.context-digest', None)
    labels.update({
        'org.opencontainers.image.title': 'Lab #145 commit capture (diagnostic only)',
        'org.opencontainers.image.base.digest': BASE_AMD64,
        'io.myceldb.build.command': 'offline-amd64-diagnostic-layer-v1',
        'io.myceldb.source.dirty': 'true',
        'io.myceldb.diagnostic.only': 'true',
        'io.myceldb.diagnostic.base-index': BASE_INDEX,
        'io.myceldb.diagnostic.binary-sha256': sha(binary),
        'io.myceldb.diagnostic.overlay-sha256': overlay_sha,
    })
    out['rootfs']['diff_ids'].append(digest(raw_layer))
    out['history'].append({'created_by': 'Lab #145 replace myceld with the instrumented diagnostic binary'})
    return out


def build(base, binary, overlay_sha):
    return build_from_verified_base(load_base(base), binary, overlay_sha)


def build_from_verified_base(verified, binary, overlay_sha):
    files, manifest, config = verified
    raw = tar_bytes({DAEMON_PATH: (binary, 0o755)})
    buf = io.BytesIO()
    with gzip.GzipFile(filename='', mode='wb', fileobj=buf, compresslevel=9, mtime=0) as gz:
        gz.write(raw)
    layer = buf.getvalue()
    new_config = canonical(derived_config(config, raw, binary, overlay_sha))
    native_manifest = canonical({'schemaVersion': 2, 'mediaType': MANIFEST, 'config': descriptor(CONFIG, new_config),
                                 'layers': [*manifest['layers'], descriptor(LAYER, layer)]})
    dist = canonical({'schemaVersion': 2, 'mediaType': INDEX,
                      'manifests': [descriptor(MANIFEST, native_manifest, platform={'os': 'linux', 'architecture':'amd64'})]})
    layout = canonical({'schemaVersion': 2, 'mediaType': INDEX, 'manifests': [descriptor(INDEX, dist,
        annotations={'io.containerd.image.name': NAME, 'org.opencontainers.image.ref.name': NAME})]})
    out = {k: (v, 0o644) for k, v in {'index.json': layout, 'oci-layout': canonical({'imageLayoutVersion':'1.0.0'})}.items()}
    for body in [new_config, layer, native_manifest, dist]:
        out[blob_path(digest(body))] = (body, 0o644)
    for desc in manifest['layers']:
        p = blob_path(desc['digest'])
        out[p] = (files[p], 0o644)
    return tar_bytes(out)


def verify(base, binary, overlay_sha, archive):
    original, old_manifest, old_config = load_base(base)
    files = read_tar(archive)
    require(json.loads(files['oci-layout']) == {'imageLayoutVersion':'1.0.0'}, 'bad layout version')
    layout = json.loads(files['index.json'])
    require(layout['schemaVersion'] == 2 and len(layout['manifests']) == 1, 'bad layout entry')
    dist = layout['manifests'][0]
    require(dist['annotations'] == {'io.containerd.image.name': NAME, 'org.opencontainers.image.ref.name': NAME}, 'unexpected import alias')
    index = json.loads(get_blob(files, dist, INDEX))
    require(index['schemaVersion'] == 2 and len(index['manifests']) == 1, 'the derivative must not copy base attestations')
    manifest_desc = index['manifests'][0]
    require(manifest_desc.get('platform') == {'os':'linux','architecture':'amd64'}, 'wrong diagnostic platform')
    manifest = json.loads(get_blob(files, manifest_desc, MANIFEST))
    cfg = json.loads(get_blob(files, manifest['config'], CONFIG))
    layers = manifest['layers']
    require(len(layers) == 6 and layers[:-1] == old_manifest['layers'], 'base layers changed')
    for d in layers[:-1]:
        p = blob_path(d['digest'])
        require(files[p] == original[p], 'base layer bytes changed')
    raw = gunzip_checked(get_blob(files, layers[-1], LAYER), cfg['rootfs']['diff_ids'][-1])
    require(cfg == derived_config(old_config, raw, binary, overlay_sha), 'config/provenance beyond allowed changes')
    with tarfile.open(fileobj=io.BytesIO(raw), mode='r:') as t:
        members = t.getmembers()
        require(len(members) == 1, 'diagnostic layer changes more than myceld')
        m = members[0]
        require(m.isfile() and m.name == DAEMON_PATH and m.mode == 0o755 and m.uid == m.gid == 0 and not m.linkname,
                'unexpected diagnostic layer entry')
        require(t.extractfile(m).read() == binary, 'executable bytes differ from the pinned daemon')
    referenced = {blob_path(d['digest']) for d in [dist, manifest_desc, manifest['config'], *layers]}
    require(set(files) == referenced | {'index.json','oci-layout'}, 'unexpected or unattested archive entries')
    require(dist['digest'] != BASE_INDEX and manifest_desc['digest'] != BASE_AMD64, 'instrumented image must have a new identity')
    return {
        'schemaVersion': 1, 'diagnosticOnly': True, 'releaseAcceptance': False, 'runtimeLoaded': False,
        'platform': 'linux/amd64', 'localImportAlias': NAME,
        'indexDigest': dist['digest'], 'manifestDigest': manifest_desc['digest'], 'configDigest': manifest['config']['digest'],
        'newLayerDigest': layers[-1]['digest'], 'newLayerDiffID': digest(raw), 'archiveSha256': sha(archive),
        'base': {'archiveSha256': BASE_ARCHIVE_SHA, 'indexDigest': BASE_INDEX, 'manifestDigest': BASE_AMD64, 'configDigest': BASE_CONFIG, 'layersUnchanged': len(layers)-1},
        'binarySha256': sha(binary), 'overlayInventorySha256': overlay_sha,
    }


def read_bounded(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as f:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_size <= LIMIT, 'expected bounded regular input file')
        data = f.read(LIMIT + 1)
        after = os.fstat(fd)
        require(len(data) == before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns, 'input changed during verification')
    require(len(data) <= LIMIT, 'input exceeds size bound')
    return data


def main():
    a = argparse.ArgumentParser(description=__doc__)
    a.add_argument('--base', type=Path, required=True)
    a.add_argument('--binary', type=Path, required=True)
    a.add_argument('--binary-sha256', required=True)
    a.add_argument('--overlay-sha256', required=True)
    a.add_argument('--archive', type=Path, required=True)
    a.add_argument('--verify-only', action='store_true')
    args = a.parse_args()
    try:
        base, binary = read_bounded(args.base), read_bounded(args.binary)
        require(sha(binary) == args.binary_sha256 and HEX.fullmatch(args.overlay_sha256), 'binary or overlay pin mismatch')
        verify_static_elf(binary)
        archive = read_bounded(args.archive) if args.verify_only else build(base, binary, args.overlay_sha256)
        receipt = verify(base, binary, args.overlay_sha256, archive)
        if not args.verify_only:
            with args.archive.open('xb') as out:
                out.write(archive)
        print(json.dumps(receipt, indent=2, sort_keys=True))
    except (ValueError, OSError, tarfile.TarError, KeyError, TypeError, EOFError, struct.error) as err:
        sys.exit(f'OCI verification failed ({type(err).__name__}).')


if __name__ == '__main__':
    main()
