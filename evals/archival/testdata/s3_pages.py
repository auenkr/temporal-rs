"""Loopback ListObjectsV2 and GetObject fixture for both visibility readers."""
import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from xml.etree import ElementTree as xml

objects = {}
for run, stamp in [('a', '2023-11-14T23:59:59'), ('b', '2023-11-15T00:00:00'),
                   ('c', '2023-11-15T00:00:00'), ('d', '2023-11-15T00:00:01')]:
    for index in ('closeTimeout', 'startTimeout'):
        key = f'archive/ns/visibility/workflowTypeName/sample/{index}/{stamp}Z/{run}'
        objects[key] = json.dumps(dict(namespaceId='ns', workflowId='wf', runId=run,
                                      workflowTypeName='sample', closeTime=stamp + 'Z',
                                      startTime=stamp + 'Z')).encode()


class Storage(BaseHTTPRequestHandler):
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
