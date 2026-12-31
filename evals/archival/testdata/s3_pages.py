"""Loopback S3 fixture for visibility readers and writers."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Condition
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from xml.etree import ElementTree as xml

objects = {}
attempts = {}
pending = {}
changed = Condition()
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
    def concurrent_put(self, key, run, body):
        # Neither PUT commits until both writers have observed a missing key.
        with changed:
            pair = pending.setdefault(key, [])
            writes = attempts.setdefault(run, [])
            writes.append(key)
            (root / (run + '.puts')).write_text(str(len(writes)))
            pair.append((body, self.headers[metadata]))
            if len(pair) == 1:
                if not changed.wait_for(lambda: key in objects, timeout=7):
                    self.send_error(400, 'second writer did not arrive')
                    return
            elif len(pair) == 2:
                # Choose by record version, independent of arrival order.
                choose = min if '/closeTimeout/' in key else max
                objects[key], hashes[key] = choose(
                    pair, key=lambda item: int(json.loads(item[0])['historyLength']))
                changed.notify_all()
            else:
                objects[key], hashes[key] = pair[-1]
        self.send_response(200)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_HEAD(self):
        key = unquote(urlsplit(self.path).path)[8:]
        if key.startswith('archive/ns/history/'):
            with (root / (key.split('/')[-3] + '.heads')).open('a') as log:
                log.write(key.split('/')[-1])
        run = key.split('/')[-1]
        if not key.startswith("archive/ns/history/") and run not in ('hash-go', 'hash-rust') and not run.startswith('race-'):
            self.send_error(403)
            return
        self.send_response(200 if key in objects else 404)
        if key in hashes:
            self.send_header(metadata, hashes[key])
        self.send_header('Content-Length', str(len(objects.get(key, b''))))
        self.end_headers()

    def do_PUT(self):
        path = unquote(urlsplit(self.path).path)
        if path.startswith('/bucket/archive/ns/history/'):
            key = path[8:]
            run, version, index = key.rsplit('/', 3)[1:]
            data = self.rfile.read(int(self.headers['Content-Length']))
            with changed:
                writes = attempts.setdefault(run, [])
                writes.append(index)
                (root / (run + '.parts')).write_text(','.join(writes))
                fail_at = '4' if run.endswith('-edges') else '1'
                if run not in ('shifted', 'conflict') and index == fail_at and writes.count(index) == 1:
                    self.send_error(400, 'injected history part failure')
                    return
                if key in objects:
                    self.send_error(409, 'duplicate history PUT')
                    return
                objects[key] = data
            self.send_response(200)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        if not path.startswith('/bucket/archive/retry/visibility/'):
            self.send_error(400)
            return
        key = path[8:]
        run = key.split('/')[-1]
        body = self.rfile.read(int(self.headers['Content-Length']))
        if run.startswith('race-'):
            return self.concurrent_put(key, run, body)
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
        if path.startswith('/bucket/archive/ns/history/'):
            with (Path(os.environ['ARCHIVE_DIR']) / (path.split('/')[-3] + '.gets')).open('a') as log:
                log.write(path.split('/')[-1])
            if path[8:] not in objects:
                self.send_response(404)
                self.end_headers()
                self.wfile.write(b'<Error><Code>NoSuchKey</Code></Error>')
                return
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


with ThreadingHTTPServer(('127.0.0.1', 0), Storage) as server:
    Path(os.environ['ARCHIVE_DIR'], 'endpoint').write_text(f'http://127.0.0.1:{server.server_port}')
    server.serve_forever()
