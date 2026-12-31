"""Commit the second object but withhold the response until the uploader dies."""
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit

root = Path(os.environ['ARCHIVE_DIR'])
objects = {}
lock = Lock()


class Store(BaseHTTPRequestHandler):
    def handle_object(self):
        key = urlsplit(self.path).path
        run, _, index = key.rsplit('/', 3)[1:]
        body = b''
        status = 200
        with lock:
            with (root / run).open('a') as log:
                log.write(self.command + index + ' ')
            if self.command == 'PUT':
                if key in objects:
                    self.send_error(409)
                    return
                objects[key] = self.rfile.read(int(self.headers['Content-Length']))
            elif key not in objects:
                status = 404
            else:
                body = objects[key]
        if self.command == 'PUT' and index == '1':
            (root / (run + '.held')).touch()
            self.connection.settimeout(30)
            self.connection.recv(1)
            return
        self.send_response(status)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.command == 'GET':
            self.wfile.write(body)

    do_HEAD = do_GET = do_PUT = handle_object


with ThreadingHTTPServer(('127.0.0.1', 0), Store) as server:
    (root / 'endpoint').write_text(f'http://127.0.0.1:{server.server_port}')
    server.serve_forever()
