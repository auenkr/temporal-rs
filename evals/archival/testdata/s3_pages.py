"""Loopback S3 fixture for visibility readers and writers."""
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from xml.etree import ElementTree as xml

objects = {}
attempts = {}
hashes = {}
metadata = "x-amz-meta-temporal-visibility-record-sha256"
root = Path(os.environ["ARCHIVE_DIR"])
for run, stamp in [('a', '2023-11-14T23:59:59'), ('b', '2023-11-15T00:00:00'),
                   ('c', '2023-11-15T00:00:00'), ('d', '2023-11-15T00:00:01')]:
    for index in ('closeTimeout', 'startTimeout'):
        key = f'archive/ns/visibility/workflowTypeName/sample/{index}/{stamp}Z/{run}'
        objects[key] = json.dumps(dict(namespaceId='ns', workflowId='wf', runId=run,
                                      workflowTypeName='sample', closeTime=stamp + 'Z',
                                      startTime=stamp + 'Z')).encode()


class Storage(BaseHTTPRequestHandler):
    def do_HEAD(self):
        key = unquote(urlsplit(self.path).path)[8:]
        run = key.split('/')[-1]
        if run not in ('hash-go', 'hash-rust'):
            self.send_error(403)
            return
        self.send_response(200 if key in objects else 404)
        if key in hashes:
            self.send_header(metadata, hashes[key])
        self.send_header('Content-Length', str(len(objects.get(key, b''))))
        self.end_headers()

    def do_PUT(self):
        path = unquote(urlsplit(self.path).path)
        if not path.startswith('/bucket/archive/retry/visibility/'):
            self.send_error(400)
            return
        key = path[8:]
        run = key.split('/')[-1]
        body = self.rfile.read(int(self.headers['Content-Length']))
        if run not in ('go-first', 'rust-first', 'hash-go', 'hash-rust') or not body:
            self.send_error(400)
            return
        writes = attempts.setdefault(run, [])
        writes.append(key)
        (root / (run + '.puts')).write_text(str(len(writes)))
        # Reject exactly the third PUT. A non-retryable HTTP response keeps
        # SDK retries from masking the partial publication under test.
        if len(writes) == 3:
            self.send_error(400, 'injected third index failure')
            return
        if run.startswith('hash-'):
            hashes[key] = self.headers[metadata]
        objects[key] = body
        self.send_response(200)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_GET(self):
        url = urlsplit(self.path)
        args = parse_qs(url.query)
        path = unquote(url.path).rstrip('/')
        if path == '/bucket' and args.get('list-type') == ['2']:
            prefix = args['prefix'][0]
            keys = sorted(key for key in objects if key.startswith(prefix))
            cursors = {f'page+/{i}=': i for i in range(1, len(keys))}
            start = cursors[args['continuation-token'][0]] if 'continuation-token' in args else 0
            end = start + int(args['max-keys'][0])
            root = xml.Element('ListBucketResult', xmlns='http://s3.amazonaws.com/doc/2006-03-01/')
            xml.SubElement(root, 'IsTruncated').text = str(end < len(keys)).lower()
            if end < len(keys):
                xml.SubElement(root, 'NextContinuationToken').text = f'page+/{end}='
            for key in keys[start:end]:
                xml.SubElement(xml.SubElement(root, 'Contents'), 'Key').text = key
            data = xml.tostring(root)
        elif path.startswith('/bucket/') and path[8:] in objects:
            data = objects[path[8:]]
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)


with HTTPServer(('127.0.0.1', 0), Storage) as server:
    Path(os.environ['ARCHIVE_DIR'], 'endpoint').write_text(f'http://127.0.0.1:{server.server_port}')
    server.serve_forever()
