from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs


class Token(BaseHTTPRequestHandler):
    def do_POST(self):
        data = parse_qs(self.rfile.read(int(self.headers['Content-Length'])))
        if self.path != '/token' or not data.get(b'assertion'):
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(b'{"access_token":"loopback-only","token_type":"Bearer","expires_in":3600}')


HTTPServer(('127.0.0.1', 4444), Token).serve_forever()
