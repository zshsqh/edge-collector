#!/usr/bin/env python3
"""Local regression; uses ports 9000/9001 and temporary databases."""
import os, socket, sqlite3, struct, subprocess, sys, tempfile, threading, time
from pathlib import Path
BUILD = Path(sys.argv[1] if len(sys.argv) > 1 else 'build').resolve()
def frame(data):
    return struct.pack('!I', len(data)) + data
def exact(sock, n):
    out = bytearray()
    while len(out) < n:
        b = sock.recv(n-len(out))
        if not b: raise EOFError('unexpected EOF')
        out.extend(b)
    return bytes(out)
def read_frame(sock):
    return exact(sock, struct.unpack('!I', exact(sock, 4))[0])
def msg(i): return f'dev1|evt{i}|{i}|1700000000000|25.3'.encode()
def wait_for(fn, sec=10):
    deadline = time.monotonic() + sec
    while time.monotonic() < deadline:
        try:
            if fn(): return
        except (OSError, sqlite3.Error): pass
        time.sleep(.03)
    raise AssertionError('timeout waiting for condition')
def connect(port=9000): return socket.create_connection(('127.0.0.1', port), timeout=5)
def query(root, sql, db='gateway'):
    with sqlite3.connect(root/'data'/f'{db}.db', timeout=1) as c:
        return c.execute(sql).fetchone()[0]
def ready(port):
    with connect(port): return True
def stop(p):
    p.terminate(); assert p.wait(timeout=15) == 0

def run_case(root, env, case):
    (root/'data').mkdir()
    procs=[]
    def start(name, overrides=None):
        p=subprocess.Popen([str(BUILD/name)], cwd=root, env={**os.environ, **env, **(overrides or {})}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        procs.append(p); return p
    try:
        g=start('gateway'); wait_for(lambda:ready(9000)); case(root,g,start)
    finally:
        for p in reversed(procs):
            if p.poll() is None:
                p.kill();p.wait()

def reliability(root,g,start):
    with connect() as s:
        for _ in range(2):
            s.sendall(frame(msg(1))); assert read_frame(s)==b'GATEWAY_STORED'
        s.sendall(frame(b'bad')); assert read_frame(s).startswith(b'REJECTED')
    assert query(root,'SELECT count(*) FROM outbox')==1
    received=threading.Event(); end=threading.Event()
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        listener.bind(('127.0.0.1',9001)); listener.listen(); listener.settimeout(.2)
        def reject():
            while not end.is_set():
                try: s,_=listener.accept()
                except socket.timeout: continue
                with s:
                    s.settimeout(3)
                    try: read_frame(s); s.sendall(frame(b'CENTER_STORE_FAILED')); received.set()
                    except (OSError,EOFError): pass
        t=threading.Thread(target=reject); t.start()
        try:
            assert received.wait(8); time.sleep(.25)
            assert query(root,'SELECT delivered FROM outbox')==0
        finally:
            end.set();t.join(4)
    c=start('center',{'CENTER_DROP_ACK_ID':'gateway01:1'});wait_for(lambda:ready(9001))
    wait_for(lambda:query(root,'SELECT delivered FROM outbox')==1,12)
    assert query(root,'SELECT count(*) FROM received_messages','center')==1
    stop(g);c.terminate();c.wait(timeout=5)
    print('PASS negative center ACK, duplicate, invalid frame, replay and dropped ACK',flush=True)

def half_close(root,g,start):
    with connect() as s:
        s.sendall(b''.join(frame(msg(i)) for i in range(1,4)))
        s.shutdown(socket.SHUT_WR)
        assert [read_frame(s) for _ in range(3)] == [b'GATEWAY_STORED']*3
        assert s.recv(1)==b''
    assert query(root,'SELECT count(*) FROM outbox')==3
    stop(g);print('PASS half-close with three pending writes',flush=True)

def full_shutdown(root,g,start):
    with connect() as s:
        s.sendall(b''.join(frame(msg(i)) for i in range(1,41)))
        # Wait until event loop responds to a rejection; guarantees frames processed.
        assert read_frame(s) == b'STORE_FAILED'
        stop(g)
    count=query(root,'SELECT count(*) FROM outbox');assert 1<=count<=40,count
    print(f'PASS saturated completion queue shutdown (durable rows={count})',flush=True)

for env, case in [({},reliability),({'EC_WRITE_DELAY_MS':'100'},half_close),({'EC_TASK_QUEUE_CAP':'32','EC_RESULT_QUEUE_CAP':'2','EC_WRITE_DELAY_MS':'250'},full_shutdown)]:
    with tempfile.TemporaryDirectory(prefix='edge-reg-') as td: run_case(Path(td),env,case)
