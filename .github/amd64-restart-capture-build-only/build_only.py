#!/usr/bin/env python3
"""Rebuild the #145 diagnostic bundle in disposable scratch. No runtime path exists."""
import argparse
import io
import json
import os
import platform
import posixpath
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import zlib
from pathlib import Path, PurePosixPath

import assemble_oci as oci
from build_io import DownloadStage, Refused, decode, fetch_public, registry_objects, require, sha

ROOT = Path(__file__).resolve().parent
REPO = 'MycelDB/mycel-lab'
WORKFLOW = '.github/workflows/amd64-restart-capture-build-only.yml'
JRE_ROOT = 'jdk-17.0.17+10-jre'
TOOLS_DOMAINS = {'dl.google.com','github.com','release-assets.githubusercontent.com','objects.githubusercontent.com',
                 'github-production-release-asset-2e65be.s3.amazonaws.com','www.antlr.org','zlib.net'}
SHA = re.compile(r'[a-f0-9]{64}')


def read_map(path):
    return decode(path.read_bytes())


def file_scope(root):
    result={}
    for directory, dirs, names in os.walk(root,followlinks=False):
        parent=Path(directory)
        for entry in dirs:
            require(not (parent/entry).is_symlink(), 'unapproved-tree-symlink')
        for entry in names:
            path=parent/entry
            info=path.lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_size <= 2*1024**2, 'nonregular-or-large-bound-file')
            result[path.relative_to(root).as_posix()]=sha(path.read_bytes())
    return result


def verify_closure(expected):
    path=ROOT/'closure.json'
    require(isinstance(expected,str) and SHA.fullmatch(expected) is not None and sha(path.read_bytes())==expected,
            'closure-sha256-mismatch')
    closure=read_map(path)
    have=file_scope(ROOT)
    have.pop('closure.json')
    require(closure==have, 'unexpected-build-input-tree')
    return closure


def check_host(local, env):
    system, machine = platform.system(), platform.machine()
    if local:
        require((system,machine)==('Darwin','arm64') and not env.get('GITHUB_ACTIONS'), 'local-proof-requires-darwin-arm64')
        return 'darwin-arm64'
    require((system,machine)==('Linux','x86_64') and env.get('RUNNER_ENVIRONMENT')=='github-hosted'
            and env.get('RUNNER_OS')=='Linux' and env.get('RUNNER_ARCH')=='X64' and env.get('ImageOS')=='ubuntu24',
            'fresh-native-github-amd64-required')
    require(env.get('GITHUB_REPOSITORY')==REPO and env.get('GITHUB_REF')=='refs/heads/main'
            and env.get('GITHUB_EVENT_NAME')=='workflow_dispatch' and env.get('GITHUB_RUN_ATTEMPT')=='1'
            and env.get('GITHUB_WORKFLOW_REF')==f'{REPO}/{WORKFLOW}@refs/heads/main', 'wrong-hosted-build-scope')
    rev=env.get('REVIEWED_WORKFLOW_REVISION','')
    require(re.fullmatch(r'[a-f0-9]{40}',rev) is not None and rev==env.get('GITHUB_SHA')==env.get('GITHUB_WORKFLOW_SHA'),
            'wrong-reviewed-workflow-revision')
    runner=env.get('REVIEWED_RUNNER_IMAGE','')
    require(re.fullmatch(r'\d{8}\.\d+\.\d+',runner) is not None and runner==env.get('ImageVersion'), 'runner-image-version-drift')
    return 'linux-amd64'


def command(args, cwd, env, label, *, capture=False, seconds=120):
    # Never surface arbitrary subprocess output or all environment/settings dumps.
    # Stdout for small typed receipts is bounded separately below.
    with tempfile.TemporaryFile(dir=env['TMPDIR']) as out:
        p=subprocess.run([str(a) for a in args],cwd=cwd,env=env,stdin=subprocess.DEVNULL,
                         stdout=out if capture else subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                         timeout=seconds,check=False)
        require(p.returncode==0,label+'-failed')
        if capture:
            require(out.tell() <= 128*1024,label+'-output-bound')
            out.seek(0)
            return out.read(128*1024+1)
    return b''


def tool_bytes(spec, *, stage):
    ceiling=spec['bytes'] if 'bytes' in spec else spec['maxBytes']
    require(type(ceiling) is int and 0 < ceiling <= 96*1024**2, 'tool-archive-size-bound')
    buf=fetch_public(spec['url'],spec['sha256'],ceiling,TOOLS_DOMAINS,stage=stage)
    require('bytes' not in spec or len(buf)==spec['bytes'], 'tool-archive-size-drift')
    return buf


def safe_archive_top(data, top):
    """Check a checksum-authenticated vendor .tar.gz before private extraction."""
    total=0
    entries=set()
    with tarfile.open(fileobj=io.BytesIO(data),mode='r:gz') as tar:
        for member in tar:
            name=PurePosixPath(member.name)
            require(name.parts and name.parts[0]==top and '..' not in name.parts and not name.is_absolute()
                    and len(entries)<30000 and str(name) not in entries, 'tar-path-bound')
            entries.add(str(name))
            require(member.isdir() or member.isfile() or member.issym() or member.islnk(), 'tar-entry-kind')
            if member.issym() or member.islnk():
                link=PurePosixPath(member.linkname)
                target=posixpath.normpath(str(name.parent/link) if member.issym() else str(link))
                require(not link.is_absolute() and (target==top or target.startswith(top+'/')), 'tar-link-bound')
            total+=member.size
            require(0 <= member.size <= 128*1024**2 and total <= 512*1024**2, 'tar-total-size-bound')
    require(bool(entries), 'empty-tool-archive')


def extract_tool(spec, alloc, env, top, *, stage):
    payload=tool_bytes(spec,stage=stage)
    safe_archive_top(payload,top)
    alloc.mkdir(mode=0o700)
    tar=alloc/'pinned.tar.gz'
    with tar.open('xb') as f:
        f.write(payload)
    command(['/usr/bin/tar','--no-same-owner','--no-same-permissions','-xzf',tar],alloc,env,'exact-tool-extract',seconds=90)
    tar.unlink()
    require((alloc/top).is_dir() and not (alloc/top).is_symlink(),'wrong-extracted-tool-root')
    return alloc/top


def fetch_source(spec, dest, env):
    require(spec['url'] in ('https://github.com/MycelDB/mycel.git','https://github.com/MycelDB/mycel-api.git')
            and re.fullmatch(r'[a-f0-9]{40}',spec['revision']) and re.fullmatch(r'[a-f0-9]{40}',spec['tree']), 'unexpected-source-pin')
    dest.mkdir(mode=0o700)
    run=lambda args, tag, **kwargs: command(['/usr/bin/git',*args],dest,env,tag,**kwargs)
    run(['init','--quiet'],'private-source-init')
    run(['-c','protocol.file.allow=never','fetch','--quiet','--no-tags','--depth=1',spec['url'],spec['revision']],
        'pinned-source-fetch',seconds=180)
    run(['-c','submodule.recurse=false','checkout','--quiet','--detach','FETCH_HEAD'],'pinned-source-checkout')
    ids=run(['rev-parse','HEAD','HEAD^{tree}'],'source-tree',capture=True).decode('ascii').splitlines()
    require(ids==[spec['revision'],spec['tree']] and not run(['status','--porcelain'],'pristine-source',capture=True), 'unpinned-source-tree')


def generate(daemon, api, go, java, jar, bindir, env, modules):
    # The tool-install version pins are backed by exact top-level module sums
    # and Go's checksum database for transitives. Nothing inherits ~/.goenv.
    for package,row in modules.items():
        version=row['version']
        output=command([go,'mod','download','-json',row['path']+'@'+version],bindir,env,'generator-module',capture=True)
        found=decode(output)
        require(all(found[key]==row[field] for key,field in (
                    ('Path','path'),('Version','version'),('Sum','sum'),('GoModSum','goModSum'))),'generator-module-sum-mismatch')
        command([go,'install',package+'@'+version],bindir,env,'build-generator-tool',seconds=600)
    require(not (daemon/'internal/gen').exists() and not (daemon/'internal/query/gql/antlr/generated').exists(),
            'generated-files-already-present')
    # Use explicit binaries/environment and never invoke the Makefile's Docker fallback.
    args=['generate','--template',daemon/'buf.gen.yaml']
    command([bindir/'buf',*args,api],daemon,env,'generate-api-protobufs')
    command([bindir/'buf',*args,daemon/'internal/clustering/proto'],daemon,env,'generate-clustering-protobufs')
    command(['/bin/bash',daemon/'scripts/write-gen-compat.sh'],daemon,env,'generate-compat-files')
    grammar=daemon/'internal/query/gql/antlr'
    command([java,'-Xmx256m','-jar',jar,'-Dlanguage=Go','-visitor','-no-listener','-package','generated',
             '-o','generated','MycelGQL.g4'],grammar,env,'generate-antlr-go')
    command([go.parent/'gofmt','-w','generated'],grammar,env,'format-antlr-go')
    actual={}
    for part in ('internal/gen','internal/query/gql/antlr/generated'):
        actual.update({part+'/'+k:v for k,v in file_scope(daemon/part).items()})
    require(actual==read_map(ROOT/'generated-sha256.json') and len(actual)==75,'generated-source-closure-drift')
    return actual


def build(work, host_kind, env):
    config=read_map(ROOT/'source-tools.json')
    spec=config['tools']
    daemon,api=work/'daemon', work/'api'
    for name, dest in (('daemon',daemon),('api',api)):
        fetch_source(config['sources'][name],dest,env)
    # Verify Git's exact preimage first. These are the only approved source edits.
    patch=ROOT/'diagnostic-source.patch'
    command(['/usr/bin/git','apply','--check',patch],daemon,env,'verify-exact-source-overlay')
    command(['/usr/bin/git','apply',patch],daemon,env,'apply-reviewed-source-overlay')
    bindir=work/'bin'
    bindir.mkdir(mode=0o700)
    # If future generation scripts accidentally use these names, fail rather
    # than touching the hosted Docker/Kubernetes runtime.
    for name in ('docker','k3d','kubectl'):
        tool=bindir/name
        tool.write_text('#!/bin/sh\nprintf "%s\\n" forbidden-runtime-command >> "$MYCEL_BUILD_TRIPWIRE"\nexit 93\n',encoding='ascii')
        tool.chmod(0o700)
    env['MYCEL_BUILD_TRIPWIRE']=str(work/'runtime-attempted')
    go_root=extract_tool(spec['go-'+host_kind],work/'go-dist',env,'go',stage=DownloadStage.GO)
    java_root=extract_tool(spec['java-'+host_kind],work/'jre-dist',env,JRE_ROOT,stage=DownloadStage.JAVA)
    go=go_root/'bin/go'
    java=java_root/('Contents/Home/bin/java' if host_kind=='darwin-arm64' else 'bin/java')
    require(go.is_file() and java.is_file() and command([go,'version'],work,env,'go-version',capture=True).strip()
            == ('go version go1.26.5 '+host_kind.replace('-','/')).encode(), 'unexpected-source-toolchain')
    jar=work/'antlr.jar'
    with jar.open('xb') as f:
        f.write(tool_bytes(spec['antlr'],stage=DownloadStage.ANTLR))
    env.update(PATH=f'{bindir}:{go_root}/bin:'+env['PATH'], GOBIN=str(bindir), GOROOT=str(go_root),
               MYCEL_API_ROOT=str(api), GOFLAGS='-modcacherw')
    generated=generate(daemon,api,go,java,jar,bindir,env,config['generatorModules'])
    command([go,'mod','download'],daemon,env,'candidate-module-download',seconds=360)
    compile_env={**env,'GOFLAGS':'','GOPROXY':'off','GOOS':'linux','GOARCH':'amd64','GOAMD64':'v1','CGO_ENABLED':'0'}
    binary=work/'myceld-linux-amd64'
    command([go,'build','-mod=readonly','-trimpath','-buildvcs=false','-ldflags=-s -w','-o',binary,'./cmd/myceld'],
            daemon,compile_env,'rebuild-pinned-diagnostic-elf',seconds=750)
    require(sha(oci.read_bounded(binary))==read_map(ROOT/'inputs/image-pin.json')['binarySha256'], 'diagnostic-elf-byte-drift')
    base=work/'verified-base'
    base.mkdir(mode=0o700)
    for name, data in registry_objects().items():
        with (base/Path(name).name).open('xb') as f:
            f.write(data)
    pack_env={**env}
    if zlib.ZLIB_RUNTIME_VERSION != '1.2.12':
        require(host_kind=='linux-amd64','local-python-zlib-pin-mismatch')
        zlib_src=extract_tool(spec['zlib'],work/'zlib-dist',env,'zlib-1.2.12',stage=DownloadStage.ZLIB)
        command(['/bin/sh',zlib_src/'configure','--shared'],zlib_src,env,'configure-pinned-compressor')
        command(['/usr/bin/make','-j2','libz.so.1.2.12'],zlib_src,env,'build-pinned-private-zlib',seconds=180)
        require((zlib_src/'libz.so.1.2.12').is_file(),'pinned-zlib-shared-object-missing')
        # No install. The isolated pack subprocess validates the loaded libz.
        soname=zlib_src/'libz.so.1'
        if not soname.exists():
            soname.symlink_to('libz.so.1.2.12')
        require(soname.resolve()==zlib_src/'libz.so.1.2.12','unexpected-private-zlib-soname')
        pack_env['LD_LIBRARY_PATH']=str(zlib_src)
    receipt=decode(command([sys.executable,'-s','-E','-B',ROOT/'pack_bundle.py',base,binary,work],work,pack_env,
                           'verify-exact-frozen-bundle',capture=True,seconds=120))
    require(not (work/'runtime-attempted').exists(), 'forbidden-runtime-command-in-build')
    require(receipt['bundleSha256']==read_map(ROOT/'bundle-pins.json')['bundleSha256'], 'final-receipt-digest-mismatch')
    return {**receipt,'baseOCIIndexDigest':oci.BASE_INDEX,'baseAMD64ManifestDigest':oci.BASE_AMD64,
            'baseAMD64ConfigDigest':oci.BASE_CONFIG,'baseFetch':'anonymous-digest-reads','generatedFilesVerified':len(generated),
            'zippedBundleUploaded':False,'buildOnly':True,'rehearsalAttempted':False,'releaseAcceptance':False}


def build_in_scratch(work, kind):
    info=work.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and stat.S_IMODE(info.st_mode) == 0o700
            and not any(work.iterdir()), 'build-scratch-not-private-and-empty')
    require(shutil.disk_usage(work).free>=10*1024**3,'insufficient-private-build-space')
    for name in ('home','tmp','cache','modules'):
        (work/name).mkdir(mode=0o700)
    env={'PATH':'/usr/bin:/bin:/usr/sbin:/sbin','LANG':'C','LC_ALL':'C','HOME':str(work/'home'),'TMPDIR':str(work/'tmp'),
         'GOENV':'off','GOWORK':'off','GOTOOLCHAIN':'local','GOPROXY':'https://proxy.golang.org',
         'GOSUMDB':'sum.golang.org','GOCACHE':str(work/'cache'),'GOMODCACHE':str(work/'modules'),
         'GIT_CONFIG_NOSYSTEM':'1','GIT_CONFIG_GLOBAL':'/dev/null','GIT_TERMINAL_PROMPT':'0'}
    return build(work,kind,env)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--closure-sha256',required=True)
    p.add_argument('--local-darwin-proof',action='store_true')
    args=p.parse_args()
    try:
        os.umask(0o077)
        kind=check_host(args.local_darwin_proof,os.environ)
        verify_closure(args.closure_sha256)
        parent=Path(tempfile.gettempdir()) if args.local_darwin_proof else Path(os.environ['RUNNER_TEMP']).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix='mycel145-build-',dir=parent) as prefix:
            receipt=build_in_scratch(Path(prefix).resolve(),kind)
        print(json.dumps({**receipt,'hostPlatform':kind,'hostedGitHubProof':not args.local_darwin_proof,
                          'runnerImageVersion':None if args.local_darwin_proof else os.environ['REVIEWED_RUNNER_IMAGE'],
                          'workflowRevision':None if args.local_darwin_proof else os.environ['REVIEWED_WORKFLOW_REVISION'],
                          'closureSha256':args.closure_sha256},indent=2,sort_keys=True))
        return 0
    except Refused as err:
        print('Build-only verification refused: '+str(err)+'.',file=sys.stderr)
    except (OSError,ValueError,KeyError,TypeError,tarfile.TarError, subprocess.SubprocessError):
        print('Build-only verification refused: bounded input or tool failure.',file=sys.stderr)
    return 1


if __name__=='__main__':
    sys.exit(main())
