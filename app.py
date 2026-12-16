import os, json, time, threading, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import smc_bot

PORT=int(os.environ.get("PORT","10000"))

# textdb.dev returns HTTP 500 for POSTs without a Content-Type header
# (python-requests omits it); add it so the bot's snapshot + state backups land.
_orig_post=smc_bot.requests.post
def _post(url,*a,**k):
    if "textdb.dev" in url:
        h=dict(k.get("headers") or {})
        h.setdefault("Content-Type","application/x-www-form-urlencoded")
        k["headers"]=h
    return _orig_post(url,*a,**k)
smc_bot.requests.post=_post

def run_bot():
    while True:
        try:
            smc_bot.main()
        except Exception:
            smc_bot.LOG("BOT fatal, restarting in 15s:", traceback.format_exc()[-600:])
            time.sleep(15)

class H(BaseHTTPRequestHandler):
    def _send(self,code,ctype,body):
        self.send_response(code); self.send_header("Content-Type",ctype)
        self.send_header("Content-Length",str(len(body))); self.end_headers()
        try: self.wfile.write(body)
        except Exception: pass
    def do_GET(self):
        p=self.path.split("?")[0]
        try:
            if p=="/health":
                try: b=open(smc_bot.HEALTH,"rb").read()
                except Exception: b=b'{"alive":"booting"}'
                self._send(200,"application/json",b)
            elif p=="/snap":
                self._send(200,"application/json",json.dumps(smc_bot.LAST_SNAP).encode())
            elif p in ("/","/index.html"):
                b=open(os.path.join(smc_bot.BASE,"index.html"),"rb").read()
                self._send(200,"text/html; charset=utf-8",b)
            else:
                self._send(404,"text/plain",b"not found")
        except Exception as e:
            self._send(500,"text/plain",repr(e).encode())
    def log_message(self,*a): pass

threading.Thread(target=run_bot,daemon=True).start()
ThreadingHTTPServer(("0.0.0.0",PORT),H).serve_forever()
