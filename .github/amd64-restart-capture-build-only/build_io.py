"""Bounded, anonymous reads for the rebuild; no Docker client or credential discovery."""
import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from enum import Enum

import assemble_oci as oci


class Refused(RuntimeError):
    pass


class DownloadStage(Enum):
    GO = 'go-toolchain'
    JAVA = 'java-runtime'
    ANTLR = 'antlr'
    ZLIB = 'zlib'
    TOKEN = 'registry-token'
    INDEX = 'base-index'
    MANIFEST = 'base-amd64-manifest'
    CONFIG = 'base-amd64-config'
    LAYER = 'base-amd64-layer'


class DownloadHop(Enum):
    ORIGIN = 'origin'
    REDIRECT = 'redirect'


def refused_status(stage, hop, status):
    # Do not interpolate the exception, response headers, body, or request URL.
    code = str(status) if type(status) is int and 100 <= status <= 599 else 'unknown'
    return Refused(f'public-download-failed {stage.value} {hop.value} http {code}')


def require(condition, message):
    if not condition:
        raise Refused(message)


def decode(data):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), 'duplicate-json-key')
        return obj
    return json.loads(data, object_pairs_hook=unique)


def sha(data):
    return hashlib.sha256(data).hexdigest()


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


# Deliberately do not load ~/.netrc or inherited proxies.
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def hostname(url):
    p = urllib.parse.urlsplit(url)
    require(p.scheme == 'https' and p.port in (None,443) and not p.username and not p.password
            and not p.fragment and p.hostname, 'unexpected-download-url')
    return p.hostname


def request(url, headers, limit, *, stage, hop=DownloadHop.ORIGIN):
    req = urllib.request.Request(url, headers={'User-Agent':'mycel-lab-build-only/1', **headers}, method='GET')
    deadline = time.monotonic()+120
    try:
        with HTTP.open(req, timeout=20) as response:
            if response.status != 200:
                raise refused_status(stage,hop,response.status)
            require(response.headers.get('Content-Encoding','identity') == 'identity', 'unexpected-download-response')
            length=response.headers.get('Content-Length')
            require(length is None or length.isascii() and length.isdecimal() and int(length) <= limit, 'advertised-size-bound')
            result=bytearray()
            while True:
                require(time.monotonic() < deadline, 'download-deadline')
                chunk=response.read(min(512*1024, limit+1-len(result)))
                if not chunk:
                    return bytes(result), None
                result.extend(chunk)
                require(len(result) <= limit, 'download-size-bound')
    except urllib.error.HTTPError as err:
        with err:
            if err.code in (301,302,303,307,308):
                return None,err.headers.get('Location','')
            raise refused_status(stage,hop,err.code) from None


def fetch_public(url, expected, limit, domains, *, stage):
    for attempt in range(3):
        require(hostname(url) in domains, 'unexpected-tool-download-host')
        hop = DownloadHop.REDIRECT if attempt else DownloadHop.ORIGIN
        response, link = request(url, {}, limit,stage=stage,hop=hop)
        if link is None:
            require(response is not None and sha(response) == expected, 'tool-sha256-mismatch')
            return response
        url = link
    raise Refused('tool-download-redirect-bound')


REGISTRY = 'https://registry-1.docker.io/v2/myceldb/mycel'
TOKEN_URL = 'https://auth.docker.io/token?service=registry.docker.io&scope=repository%3Amyceldb%2Fmycel%3Apull'
STORAGE_DOMAINS = {'production.cloudfront.docker.com','production.cloudflare.docker.com',
                   'docker-images-prod.6aa30f8b08e16409b46e0173d6de2f56.r2.cloudflarestorage.com'}


def registry_objects():
    token_body, redirect = request(TOKEN_URL, {}, 64*1024,stage=DownloadStage.TOKEN)
    require(redirect is None and token_body is not None, 'anonymous-token-redirect')
    token=decode(token_body)['token']
    require(isinstance(token,str) and 0 < len(token) <= 16000 and all(c.isascii() and (c.isalnum() or c in '-_.') for c in token),
            'invalid-anonymous-token')
    headers={'Authorization':'Bearer '+token}
    files={}
    accept=oci.INDEX+', '+oci.MANIFEST

    def get(pin, limit, *, stage, manifest=False, size=None):
        name=oci.blob_path(pin)  # also validates the digest grammar
        require(name not in files, 'duplicate-oci-object')
        kind='manifests' if manifest else 'blobs'
        data,redirect=request(REGISTRY+'/'+kind+'/'+pin, {**headers,'Accept':accept} if manifest else headers,limit,stage=stage)
        if redirect is not None:
            require(not manifest and hostname(redirect) in STORAGE_DOMAINS, 'unapproved-oci-redirect')
            # Do not forward the registry bearer to blob storage.
            data, second=request(redirect,{},limit,stage=stage,hop=DownloadHop.REDIRECT)
            require(second is None, 'secondary-oci-redirect')
        require(data is not None and (size is None or len(data) == size) and sha(data)==pin[7:], 'oci-object-byte-mismatch')
        files[name]=data
        return data

    index=decode(get(oci.BASE_INDEX,256*1024,stage=DownloadStage.INDEX,manifest=True))
    require(index['mediaType']==oci.INDEX and index['schemaVersion']==2, 'unexpected-index-format')
    selected=[r for r in index['manifests'] if r.get('platform')=={'architecture':'amd64','os':'linux'}]
    require(len(selected)==1 and selected[0]['digest']==oci.BASE_AMD64 and selected[0]['mediaType']==oci.MANIFEST
            and type(selected[0]['size']) is int and 0 < selected[0]['size'] <= 64*1024, 'base-amd64-descriptor-drift')
    manifest=decode(get(oci.BASE_AMD64,selected[0]['size'],stage=DownloadStage.MANIFEST,manifest=True,size=selected[0]['size']))
    layers=manifest['layers']
    config=manifest['config']
    require(manifest['mediaType']==oci.MANIFEST and manifest['schemaVersion']==2 and config['digest']==oci.BASE_CONFIG
            and config['mediaType']==oci.CONFIG and type(config['size']) is int and 0 < config['size'] <= 64*1024
            and len(layers)==5, 'base-manifest-drift')
    get(oci.BASE_CONFIG,config['size'],stage=DownloadStage.CONFIG,size=config['size'])
    all_bytes=0
    for layer in layers:
        size=layer['size']
        require(type(size) is int and 0 < size <= 64*1024**2 and layer['mediaType']==oci.LAYER, 'base-layer-limit')
        all_bytes += size
        require(all_bytes <= 64*1024**2, 'base-compressed-closure-limit')
        get(layer['digest'],size,stage=DownloadStage.LAYER,size=size)
    return files
