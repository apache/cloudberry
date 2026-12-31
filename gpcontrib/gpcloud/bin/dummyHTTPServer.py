#!/usr/bin/env python3

"""
Very simple HTTP server in python.
Usage::
    ./dummyHTTPServer.py [<port>]
Send a GET request::
    curl http://localhost
Send a HEAD request::
    curl -I http://localhost
Send a POST request::
    curl -d "foo=bar&bin=baz" http://localhost
"""

from http.server import BaseHTTPRequestHandler, HTTPServer
import socketserver
import getopt
import sys
import os
import ssl
import time

help_msg = '''./dummyHTTPServer.py 
[-h] | [-p (--port=) <port>][-f (--filename=) <filename>][-s][-t(--type=)<S|PARAM_S>]
Options:
    -h : print this help info
    -p --port=: http listen port
    -f --filename=: content filename path
    -t --type=: Parameter_Server server or Common_Server
    -s: use ssl connection
    '''
filename = "data/s3httptest.conf"
class S(BaseHTTPRequestHandler):
    # Cloudberry: the unit tests used to ask www.bing.com for these answers.

    def _reply(self, content=b'', status=200):
        # like most servers, refuse a Host header that is not a host name
        if '/' in self.headers.get('Host', ''):
            status, content = 400, b''
        elif self.path.startswith('/missing'):
            status, content = 404, b''
        self.send_response(status)
        self.send_header('Content-type', 'text/plain')
        self.send_header('Content-Length', len(content))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(content)

    def _read_body(self):
        return self.rfile.read(int(self.headers.get('Content-Length', 0)))

    def do_GET(self):
        self._reply(b'Pong to GET\n' * 1000)

    def do_HEAD(self):
        self._reply()

    def do_PUT(self):
        # Just bounce the request back
        self._reply(self._read_body())

    def do_POST(self):
        # Just bounce the request back, or the query if there is no body
        content = self._read_body()
        self._reply(content or self.path.partition('?')[2].encode('utf8'))

    def do_DELETE(self):
        self._read_body()
        self._reply()

class PARAM_S(BaseHTTPRequestHandler):
    def _set_headers(self,length = 0):
        self.send_response(200)
        self.send_header('Content-type', 'text/plain')
        self.send_header('Content-Length', length)
        self.end_headers()

    def _getcontent(self):
        content = ""
        if filename != "":
            try:
                with open(filename, 'r') as f:
                    content = f.read()
            except Exception:
                print("Can not open file:%s" % filename)
        return content.encode('utf8')

    def do_GET(self):
        try:
            if self.headers['S3_Param_Req']:
                content = self._getcontent()
                self._set_headers(len(content))
                # Cloudberry: in two pieces, as a network may deliver it
                self.wfile.write(content[:len(content) // 2])
                self.wfile.flush()
                time.sleep(0.2)
                self.wfile.write(content[len(content) // 2:])
            else:
                self._set_headers(0)
        except KeyError:
            print("Header missing S3_Param_Req")
            self._set_headers(0)

def run(server_class=HTTPServer, handler_class=S, port=8553, https=False):
    server_address = ('127.0.0.1', port)
    handler_class.protocol_version = 'HTTP/1.1'
    httpd = server_class(server_address, handler_class)
    if https:
        # Cloudberry: the server runs in a data directory of the demo cluster,
        # which has the certificates of gpfdists
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain("gpfdists/server.crt", "gpfdists/server.key")
        httpd.socket = context.wrap_socket(httpd.socket, server_side=True)
    print('Starting http server...')
    httpd.serve_forever()

if __name__ == "__main__":
    from sys import argv
    port = 8553
    servertype = "S"
    use_ssl = False
    try:
        opts, args = getopt.getopt(argv[1:],"hsp:f:t:",["--port=","--filename=", "--type="])
    except getopt.GetoptError:
        print(help_msg)
        sys.exit(2)
    for opt, arg in opts:
        if opt == '-h':
            print(help_msg)
            sys.exit(0)
        elif opt == '-s':
            use_ssl = True
        elif opt in ("-p", "--port"):
            port = int(arg)
        elif opt in ("-f", "--filename"):
            filename = arg
        elif opt in ("-t", "--type"):
            servertype = arg
    if servertype == "Common_Server":
        run(handler_class=S, port=port)
    else:
        run(handler_class=PARAM_S, port=port, https=use_ssl)

