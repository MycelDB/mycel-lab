#!/usr/bin/env python3
"""Reconstruct the exact diagnostic ZIP in private scratch, never in a public artifact."""
import io
import json
import re
import sys
import zipfile
import zlib
from pathlib import Path

import assemble_oci as oci
from build_io import decode, require, sha
from inputs import prepare_bundle as native

ROOT = Path(__file__).resolve().parent
PINNED_ZLIB = '1.2.12'
BUNDLE_NAME = 'rehearsal-bundle.zip'


def generate(base, elf, working_dir):
    require(zlib.ZLIB_RUNTIME_VERSION == PINNED_ZLIB, 'compression-runtime-drift')
    pins=decode((ROOT/'bundle-pins.json').read_bytes())
    inputs=ROOT/'inputs'
    plan_raw=(inputs/'plan.json').read_bytes()
    require(sha(plan_raw)==pins['planSha256'], 'frozen-native-plan-drift')
    plan=decode(plan_raw)
    image=decode((inputs/'image-pin.json').read_bytes())
    require(image['diagnosticOnly'] is True and image['releaseAcceptance'] is False and image['runtimeLoaded'] is False
            and image['platform']=='linux/amd64' and image['manifestDigest']==pins['manifestDigest']
            and image['configDigest']==pins['configDigest'] and sha(elf)==image['binarySha256'], 'diagnostic-image-pin-drift')
    require(plan['releaseAcceptance'] is False and plan['allowGitHubDispatch'] is False and plan['graphActors']==0
            and plan['timedWorkload'] is False and plan['podImageDigest']==image['manifestDigest']
            and plan['podImageConfig']==image['configDigest'], 'frozen-native-plan-not-rehearsal-only')
    oci.verify_static_elf(elf)
    archive=oci.build_from_verified_base(oci.load_base_objects(base),elf,image['overlayInventorySha256'])
    require(sha(archive)==image['archiveSha256'], 'diagnostic-oci-envelope-byte-drift')
    original=working_dir/'diagnostic-reconstruction.oci.tar'
    with original.open('xb') as f:
        f.write(archive)
    imported=native.import_archive(original,image)
    require(sha(imported)==pins['nativeImportSha256'], 'native-import-byte-drift')
    rendered=native.manifests(decode((inputs/'statefulset-source.json').read_bytes()),image)
    generated={name:native.json_bytes(data) for name,data in rendered.items()}
    generated['native-import.oci.tar']=imported
    names=sorted(set(plan['inputsSha256'])|{'plan.json'})
    require(names==pins['fileNames'] and len(names)==12, 'unexpected-frozen-zip-members')
    static=set(names)-set(generated)
    require({p.name for p in inputs.iterdir() if p.is_file()}==static, 'unexpected-static-inputs')
    buffer=io.BytesIO()
    with zipfile.ZipFile(buffer,'w',compression=zipfile.ZIP_STORED) as z:
        for name in names:
            require(re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]+',name) is not None, 'unexpected-zip-member-name')
            data=generated[name] if name in generated else (inputs/name).read_bytes()
            require(name=='plan.json' or sha(data)==plan['inputsSha256'][name], 'frozen-member-byte-drift')
            cfg=zipfile.ZipInfo(name,(1980,1,1,0,0,0))
            cfg.create_system=3
            cfg.external_attr=(0o100600<<16)
            z.writestr(cfg,data)
    pinned_bytes=buffer.getvalue()
    require(len(pinned_bytes)==pins['bundleBytes'] and sha(pinned_bytes)==pins['bundleSha256'], 'frozen-zip-byte-drift')
    with (working_dir/BUNDLE_NAME).open('xb') as f:
        f.write(pinned_bytes)
    return {'bundleSha256':sha(pinned_bytes),'bundleBytes':len(pinned_bytes),'nativePlanSha256':pins['planSha256'],
            'diagnosticImageManifestDigest':pins['manifestDigest'],'diagnosticImageConfigDigest':pins['configDigest'],
            'diagnosticOCIArchiveSha256':image['archiveSha256'],'nativeImportSha256':sha(imported),
            'linuxAMD64DaemonSha256':sha(elf),'zlibRuntime':zlib.ZLIB_RUNTIME_VERSION}


def main():
    root, binary, scratch = map(Path,sys.argv[1:])
    base={}
    files=list(root.iterdir())
    require(len(files)==8, 'base-population-count-drift')  # index, manifest, config, 5 AMD64 layers
    for p in files:
        require(re.fullmatch(r'[a-f0-9]{64}',p.name) is not None, 'unapproved-base-object-filename')
        base[oci.blob_path('sha256:'+p.name)]=oci.read_bounded(p)
    print(json.dumps(generate(base,oci.read_bounded(binary),scratch),sort_keys=True))


if __name__ == '__main__':
    main()
