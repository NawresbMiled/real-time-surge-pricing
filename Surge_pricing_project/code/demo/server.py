import http.client, json, os, socket, threading, time, urllib.request
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

FMT = "%Y-%m-%d %H:%M:%S"
FLINK = os.environ.get("FLINK", "http://jobmanager:8081")
DOCKER_SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
CRASH_WAIT = float(os.environ.get("CRASH_WAIT", "15"))
SQL_CMD = ("sed -e 's/__WM__/5/g' -e 's/__TOPIC__/surge-prices/g' /sql/surge_template.sql > /tmp/job.sql "
           "&& ./bin/sql-client.sh -f /tmp/job.sql")
REPLAY_CMD = ["python", "/work/producer/producer.py", "2026-09-14 17:00", "0.125", "30"]
NETWORK = "uber-surge_default"

lock = threading.Lock()

def fresh():
    return {"zones": {}, "series": {}, "count": 0, "last_rx": 0.0, "max_window": "", "first": ""}

state = fresh()
ctl = {"stage": "Ready. Press Start demo.", "busy": False}

# ---------- Kafka consumer ----------
def consume():
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": "kafka:19092", "group.id": "demo-" + str(time.time()),
                  "auto.offset.reset": "latest", "enable.auto.commit": False})
    c.subscribe(["surge-prices"])
    while True:
        m = c.poll(0.5)
        if m is None or m.error():
            continue
        r = json.loads(m.value())
        with lock:
            state["count"] += 1
            state["last_rx"] = time.time()
            ws = r["window_start"]
            if r["demand"] == 0:
                continue
            if not state["first"]:
                state["first"] = ws
            if datetime.strptime(ws, FMT) < datetime.strptime(state["first"], FMT) + timedelta(minutes=10):
                continue
            state["zones"][r["zone"]] = r
            s = state["series"].setdefault(ws, [0.0, 0])
            s[0] += r["surge"] * r["demand"]
            s[1] += r["demand"]
            if ws > state["max_window"]:
                state["max_window"] = ws

def snapshot():
    with lock:
        mw = state["max_window"]
        age = (time.time() - state["last_rx"]) if state["last_rx"] else None
        top = []
        if mw:
            lim = datetime.strptime(mw, FMT) - timedelta(minutes=10)
            for z in state["zones"].values():
                if z["demand"] >= 5 and datetime.strptime(z["window_start"], FMT) >= lim:
                    top.append(z)
            top = sorted(top, key=lambda z: -z["surge"])[:10]
        ser = sorted(state["series"].items())[-90:]
        series = [[k, round(v[0] / v[1], 3) if v[1] else 1.0] for k, v in ser]
        return {"count": state["count"], "age": age, "clock": mw, "top": top, "series": series,
                "stage": ctl["stage"], "busy": ctl["busy"]}

# ---------- Docker (through the socket) and Flink (REST) ----------
class UnixConn(http.client.HTTPConnection):
    def __init__(self, path, timeout=60):
        super().__init__("localhost", timeout=timeout)
        self.path = path
    def connect(self):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self.path)
        self.sock = s

def docker(method, path, body=None):
    c = UnixConn(DOCKER_SOCK)
    try:
        headers, data = {}, None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        c.request(method, path, body=data, headers=headers)
        r = c.getresponse()
        return r.status, r.read()
    finally:
        c.close()

def djson(raw):
    try:
        return json.loads(raw)
    except Exception:
        return {}

def flink(method, path):
    req = urllib.request.Request(FLINK + path, method=method)
    with urllib.request.urlopen(req, timeout=10) as r:
        raw = r.read()
    return json.loads(raw) if raw else {}

def flink_jobs():
    return flink("GET", "/jobs/overview").get("jobs", [])

def set_stage(t):
    with lock:
        ctl["stage"] = t

def start_demo():
    try:
        set_stage("Resetting the dashboard")
        with lock:
            state.clear()
            state.update(fresh())
        set_stage("Checking that the Flink worker is running")
        docker("POST", "/containers/taskmanager/start")
        time.sleep(3)
        set_stage("Stopping the previous Flink job")
        active = ("RUNNING", "RESTARTING", "CANCELLING", "CREATED")
        for j in flink_jobs():
            if j["state"] in ("RUNNING", "RESTARTING", "CREATED"):
                try:
                    flink("PATCH", "/jobs/%s?mode=cancel" % j["jid"])
                except Exception:
                    pass
        for _ in range(30):
            if not [j for j in flink_jobs() if j["state"] in active]:
                break
            time.sleep(1)
        set_stage("Submitting the Flink job (watermark 5 s)")
        code, raw = docker("POST", "/containers/jobmanager/exec",
                           {"AttachStdout": True, "AttachStderr": True, "WorkingDir": "/opt/flink",
                            "Cmd": ["bash", "-c", SQL_CMD]})
        eid = djson(raw).get("Id")
        if not eid:
            raise RuntimeError("could not run the Flink SQL client: %s" % raw[:200])
        docker("POST", "/exec/%s/start" % eid, {"Detach": True, "Tty": False})
        info = {}
        for _ in range(120):
            info = djson(docker("GET", "/exec/%s/json" % eid)[1])
            if not info.get("Running", False):
                break
            time.sleep(1)
        if info.get("ExitCode", 1) != 0:
            raise RuntimeError("the Flink SQL client failed (exit code %s)" % info.get("ExitCode"))
        set_stage("Waiting for the Flink job to be RUNNING")
        for _ in range(60):
            if any(j["state"] == "RUNNING" for j in flink_jobs()):
                break
            time.sleep(1)
        time.sleep(5)
        set_stage("Starting the replay")
        own = djson(docker("GET", "/containers/%s/json" % socket.gethostname())[1])
        binds = [b for b in (own.get("HostConfig", {}).get("Binds") or []) if "docker.sock" not in b]
        docker("DELETE", "/containers/replay?force=true")
        code, raw = docker("POST", "/containers/create?name=replay",
                           {"Image": "surge-tools", "Cmd": REPLAY_CMD,
                            "HostConfig": {"Binds": binds, "NetworkMode": NETWORK, "AutoRemove": True}})
        if code >= 300:
            raise RuntimeError("could not create the replay: %s" % raw[:200])
        docker("POST", "/containers/replay/start")
        set_stage("Replay running. Prices appear in about a minute.")
    except Exception as e:
        set_stage("Error: %s" % e)
    finally:
        with lock:
            ctl["busy"] = False

def crash_worker():
    try:
        set_stage("Killing the Flink worker")
        docker("POST", "/containers/taskmanager/kill")
        set_stage("Worker is DOWN. Restarting in %d seconds" % CRASH_WAIT)
        time.sleep(CRASH_WAIT)
        docker("POST", "/containers/taskmanager/start")
        set_stage("Worker restarted. Flink is recovering from its last checkpoint")
    except Exception as e:
        set_stage("Error: %s" % e)
    finally:
        with lock:
            ctl["busy"] = False

def launch(fn):
    with lock:
        if ctl["busy"]:
            return False
        ctl["busy"] = True
    threading.Thread(target=fn, daemon=True).start()
    return True

PAGE = """<!doctype html><meta charset="utf-8"><title>Live surge pricing</title>
<style>
body{margin:0;background:#0f1419;color:#e6edf3;font-family:Segoe UI,Arial,sans-serif}
header{display:flex;justify-content:space-between;align-items:center;gap:16px;padding:14px 28px;border-bottom:1px solid #263041}
h1{font-size:22px;margin:0}
#clock{font-size:32px;font-variant-numeric:tabular-nums}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:24px;padding:20px 28px}
.card{background:#161d27;border-radius:12px;padding:18px}
h2{margin:0 0 12px;font-size:17px;color:#9fb0c3;font-weight:600}
.row{display:flex;align-items:center;gap:10px;margin:8px 0}
.zone{width:80px;color:#9fb0c3}
.track{flex:1}
.bar{height:22px;border-radius:5px;background:linear-gradient(90deg,#f5a623,#e5484d);transition:width .6s}
.val{width:56px;text-align:right;font-weight:700}
.small{width:90px;color:#9fb0c3;font-size:13px}
#status{padding:6px 14px;border-radius:20px;font-weight:600;font-size:15px;white-space:nowrap}
.ok{background:#12351f;color:#4ade80}.bad{background:#4a1518;color:#ff7b7b}.wait{background:#26303d;color:#9fb0c3}
.foot{padding:0 28px 18px;color:#6b7c90;font-size:13px}
.ctl{display:flex;align-items:center;gap:12px;padding:12px 28px;border-bottom:1px solid #263041}
button{font:600 16px Segoe UI,Arial,sans-serif;border-radius:999px;padding:10px 22px;cursor:pointer;border:1px solid #3a4658;background:#e6edf3;color:#0f1419}
button.red{background:transparent;color:#ff7b7b;border-color:#7a2a2f}
button:disabled{opacity:.45;cursor:default}
#stage{color:#f5a623;font-size:16px}
</style>
<header><div><h1>Real-time surge pricing: Kafka + Flink</h1>
<div class="foot" style="padding:4px 0 0">Replay of NYC Uber trips, simplified model</div></div>
<div id="clock">--</div><div id="status" class="wait">Waiting for data</div></header>
<div class="ctl"><button id="bStart" type="button">Start demo</button><button id="bCrash" class="red" type="button">Crash worker</button><span id="stage"></span></div>
<div class="grid">
<div class="card"><h2>Top 10 zones by surge (last 10 simulated minutes)</h2><div id="top"></div></div>
<div class="card"><h2>City-wide average surge (weighted by demand)</h2>
<svg id="chart" viewBox="0 0 560 240" width="100%"></svg>
<div id="count" class="foot" style="padding:8px 0 0"></div></div></div>
<script>
function draw(d){
  document.getElementById('clock').textContent = d.clock ? d.clock.slice(5,16) : '--';
  var st=document.getElementById('status');
  if(d.age===null){st.className='wait';st.textContent='Waiting for data';}
  else if(d.age<4){st.className='ok';st.textContent='LIVE: prices arriving';}
  else{st.className='bad';st.textContent='NO PRICES for '+Math.round(d.age)+' s';}
  document.getElementById('stage').textContent=d.stage;
  document.getElementById('bStart').disabled=d.busy;
  document.getElementById('bCrash').disabled=d.busy;
  var h='';
  d.top.forEach(function(z){
    var w=Math.max(3,(z.surge-1)/2*100);
    h+='<div class="row"><div class="zone">Zone '+z.zone+'</div><div class="track"><div class="bar" style="width:'+w+'%"></div></div><div class="val">'+z.surge.toFixed(2)+'x</div><div class="small">d '+z.demand+' / s '+z.supply+'</div></div>';
  });
  document.getElementById('top').innerHTML=h||'<div class="small">no data yet</div>';
  var s=d.series, svg='<line x1="40" y1="200" x2="550" y2="200" stroke="#263041"/><line x1="40" y1="20" x2="40" y2="200" stroke="#263041"/>';
  [1,1.5,2,2.5,3].forEach(function(v){var y=200-(v-1)/2*180;svg+='<text x="4" y="'+(y+4)+'" fill="#6b7c90" font-size="11">'+v.toFixed(1)+'</text><line x1="40" y1="'+y+'" x2="550" y2="'+y+'" stroke="#1d2735"/>';});
  if(s.length>1){var pts=s.map(function(p,i){var x=40+i*(510/(Math.max(s.length-1,1)));var y=200-(Math.min(3,Math.max(1,p[1]))-1)/2*180;return x+','+y;}).join(' ');
    svg+='<polyline fill="none" stroke="#f5a623" stroke-width="2.5" points="'+pts+'"/>';}
  document.getElementById('chart').innerHTML=svg;
  document.getElementById('count').textContent=d.count+' prices received from Kafka';
}
function tick(){fetch('/data').then(function(r){return r.json();}).then(draw).catch(function(){});}
function post(p){fetch(p,{method:'POST'}).then(function(r){return r.json();}).then(function(j){if(!j.ok){document.getElementById('stage').textContent=j.msg;}tick();}).catch(function(){});}
document.getElementById('bStart').addEventListener('click',function(){post('/api/start');});
document.getElementById('bCrash').addEventListener('click',function(){post('/api/crash');});
setInterval(tick,1000);tick();
</script>"""

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def send(self, body, ctype, code=200):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        if self.path.startswith("/data"):
            self.send(json.dumps(snapshot()).encode(), "application/json")
        else:
            self.send(PAGE.encode(), "text/html; charset=utf-8")
    def do_POST(self):
        if self.path == "/api/start":
            fn = start_demo
        elif self.path == "/api/crash":
            fn = crash_worker
        else:
            self.send(b'{"ok":false,"msg":"unknown"}', "application/json", 404)
            return
        ok = launch(fn)
        msg = "started" if ok else "Another action is still running"
        self.send(json.dumps({"ok": ok, "msg": msg}).encode(), "application/json")

if __name__ == "__main__":
    if not os.environ.get("NO_KAFKA"):
        threading.Thread(target=consume, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", "8000"))), H).serve_forever()
