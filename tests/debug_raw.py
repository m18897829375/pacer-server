"""Byte-level probe: what does the client actually receive from pacer?"""
import socket
import sys
import time

CONTENT = "总结：" + ("发票是企业经营活动中记录交易的核心凭证，包含发票号、金额、税额。" * 400)

BODY = ('{"model":"moe-a3b","messages":[{"role":"user","content":"' + CONTENT +
        '"}],"max_tokens":128,"temperature":0,"stream":true}')


def probe(port: int, label: str):
    s = socket.create_connection(("127.0.0.1", port), timeout=15)
    req = (f"POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
           "Content-Type: application/json\r\n"
           "Authorization: Bearer local-vllm-none\r\n"
           f"Content-Length: {len(BODY.encode())}\r\n"
           "Connection: close\r\n\r\n") + BODY
    s.sendall(req.encode())
    s.settimeout(10)
    buf = b""
    t0 = time.time()
    try:
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            buf += chunk
            if time.time() - t0 > 30:
                print(label, "TIMEOUT at 30s")
                break
    except socket.timeout:
        print(label, "SOCKET READ TIMEOUT (stall!)")
    elapsed = time.time() - t0
    head, _, body = buf.partition(b"\r\n\r\n")
    print(f"=== {label} ===")
    print("elapsed %.2fs, total bytes %d" % (elapsed, len(buf)))
    print(head.decode(errors="replace")[:500])
    print("--- body tail ---")
    print(body.decode(errors="replace")[-400:])
    print("body ends with DONE+close:", b"[DONE]" in body[-200:])


probe(6017, "DIRECT engine")
probe(6020, "VIA pacer")
