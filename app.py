from flask import Flask, request, jsonify, render_template, render_template_string, session, Response
from flask_cors import CORS
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
import uuid, datetime, smtplib, json, os, sqlite3, socket, queue, threading, time as _time_module
import subprocess, sys

app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = "pertamina-bpg-secret-2024"
CORS(app)

# ================= DATABASE LOCK (Thread Safety) =================
db_lock = threading.Lock()

# ================= SSE (Server-Sent Events) — PUSH REALTIME =================
_sse_clients = []
_sse_lock = threading.Lock()

def notify_sse_clients(data_dict):
    """Push data drum terbaru ke SEMUA client browser yang terhubung via SSE."""
    payload = "data: " + json.dumps(data_dict) + "\n\n"
    with _sse_lock:
        dead = []
        for q in _sse_clients:
            try:
                q.put_nowait(payload)
            except queue.Full:
                dead.append(q)
        for q in dead:
            _sse_clients.remove(q)

@app.route("/stream")
def stream():
    """SSE endpoint — browser subscribe untuk menerima push realtime."""
    def generate():
        client_q = queue.Queue(maxsize=20)
        with _sse_lock:
            _sse_clients.append(client_q)
        try:
            yield "data: " + json.dumps({
                "daily": drum_data["daily"],
                "monthly": drum_data["monthly"],
                "yearly": drum_data["yearly"]
            }) + "\n\n"
            while True:
                try:
                    msg = client_q.get(timeout=20)
                    yield msg
                except queue.Empty:
                    yield ": keepalive\n\n"
        except GeneratorExit:
            pass
        finally:
            with _sse_lock:
                try:
                    _sse_clients.remove(client_q)
                except ValueError:
                    pass

    return Response(
        generate(),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        }
    )

# ================= CAMERA FEED (MJPEG Stream) =================
_camera_frame      = None          # bytes: JPEG frame terbaru (in-memory)
_camera_frame_lock = threading.Lock()
_camera_status     = {"running": False, "index": None, "backend": None, "fps": 0.0}
_last_frame_time   = [0.0]         # timestamp terakhir frame diterima

LATEST_FRAME_FILE  = "latest_frame.jpg"   # file fallback dari detector.py

def _load_frame_from_file():
    """Baca JPEG dari latest_frame.jpg sebagai fallback jika in-memory kosong."""
    try:
        if os.path.exists(LATEST_FRAME_FILE):
            with open(LATEST_FRAME_FILE, "rb") as f:
                data = f.read()
            if data:
                return data
    except Exception:
        pass
    return None

def push_camera_frame(jpeg_bytes):
    """Dipanggil oleh detector.py untuk update frame terbaru."""
    global _camera_frame
    with _camera_frame_lock:
        _camera_frame = jpeg_bytes
    _last_frame_time[0] = _time_module.time()

def _check_camera_timeout():
    """Thread: set running=False jika tidak ada frame selama 10 detik."""
    while True:
        _time_module.sleep(5)
        if _camera_status["running"]:
            elapsed = _time_module.time() - _last_frame_time[0]
            if elapsed > 10:
                _camera_status["running"] = False
                # Juga bersihkan in-memory frame agar overlay tampil
                with _camera_frame_lock:
                    global _camera_frame
                    _camera_frame = None

threading.Thread(target=_check_camera_timeout, daemon=True).start()

@app.route("/camera-feed")
def camera_feed():
    """MJPEG stream — browser <img> bisa langsung menampilkan live feed kamera."""
    def generate():
        while True:
            # Prioritas 1: in-memory frame (dikirim via HTTP POST dari detector)
            with _camera_frame_lock:
                frame = _camera_frame

            # Prioritas 2: baca dari file latest_frame.jpg (ditulis langsung oleh detector)
            if not frame:
                frame = _load_frame_from_file()

            if frame:
                yield (b"--frame\r\n"
                       b"Content-Type: image/jpeg\r\n\r\n" + frame + b"\r\n")
            _time_module.sleep(0.05)  # ~20 fps max

    return Response(
        generate(),
        mimetype="multipart/x-mixed-replace; boundary=frame",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )

@app.route("/camera-status")
def camera_status_api():
    """Status detektor kamera — running/stopped, index, fps."""
    with _camera_frame_lock:
        has_frame_mem = _camera_frame is not None
    has_frame_file = os.path.exists(LATEST_FRAME_FILE) and os.path.getsize(LATEST_FRAME_FILE) > 0

    # Cek usia file (jika lebih dari 15 detik, anggap kamera mati)
    file_fresh = False
    if has_frame_file:
        try:
            age = _time_module.time() - os.path.getmtime(LATEST_FRAME_FILE)
            file_fresh = age < 15
        except Exception:
            pass

    has_frame = has_frame_mem or file_fresh

    # Jika file fresh tapi status running masih False, update otomatis
    if file_fresh and not _camera_status["running"]:
        _camera_status["running"] = True
        _last_frame_time[0] = _time_module.time()

    return jsonify({
        "running": _camera_status["running"] or file_fresh,
        "has_frame": has_frame,
        "index": _camera_status["index"],
        "backend": _camera_status["backend"],
        "fps": _camera_status["fps"]
    })

@app.route("/push-frame", methods=["POST"])
def push_frame():
    """Detector.py mengirim JPEG frame ke sini — disimpan untuk di-stream ke browser.
    Endpoint ini hanya menerima dari localhost (detector berjalan di Raspi yang sama).
    """
    global _camera_status
    if request.remote_addr not in ("127.0.0.1", "::1"):
        return jsonify({"error": "forbidden"}), 403
    jpeg = request.data
    if jpeg:
        push_camera_frame(jpeg)
        _camera_status["running"] = True
    return jsonify({"ok": True})

@app.route("/detector-status", methods=["POST"])
def detector_status_update():
    """Detector.py melaporkan status kamera (index, backend, fps)."""
    global _camera_status
    if request.remote_addr not in ("127.0.0.1", "::1"):
        return jsonify({"error": "forbidden"}), 403
    data = request.json or {}
    _camera_status.update({
        "running": data.get("running", False),
        "index":   data.get("index"),
        "backend": data.get("backend"),
        "fps":     data.get("fps", 0.0)
    })
    _last_frame_time[0] = _time_module.time()
    return jsonify({"ok": True})

# ================= KONFIGURASI BASE URL =================
BASE_URL_OVERRIDE = ""  # Kosongkan agar URL otomatis mengikuti IP LAN perangkat

def get_server_base_url():
    """Dapatkan base URL server untuk link email. Gunakan BASE_URL_OVERRIDE jika diset."""
    if BASE_URL_OVERRIDE:
        return BASE_URL_OVERRIDE.rstrip("/")
    # Auto-deteksi IP LAN (metode 1: UDP trick)
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.settimeout(1)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        if ip and not ip.startswith("127."):
            return f"http://{ip}:5000"
    except Exception:
        pass
    # Metode 2: hostname lookup
    try:
        hostname = socket.gethostname()
        ip = socket.gethostbyname(hostname)
        if ip and not ip.startswith("127."):
            return f"http://{ip}:5000"
    except Exception:
        pass
    return "http://127.0.0.1:5000"

# ================= DATABASE INIT =================
conn = sqlite3.connect("database.db", check_same_thread=False)
cursor = conn.cursor()

cursor.execute("""
CREATE TABLE IF NOT EXISTS users (
    token TEXT,
    nip TEXT,
    email TEXT,
    password TEXT,
    active INTEGER,
    approved INTEGER
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS login_logs (
    nip TEXT,
    email TEXT,
    time TEXT
)
""")
conn.commit()

# ================= JSON FILE INIT =================
if not os.path.exists("users.json"):
    with open("users.json", "w") as f:
        json.dump({}, f)

if not os.path.exists("login_logs.json"):
    with open("login_logs.json", "w") as f:
        json.dump([], f)

if not os.path.exists("drum_history.json"):
    with open("drum_history.json", "w") as f:
        json.dump({"daily": {}, "monthly": {}, "yearly": {}}, f)

if not os.path.exists("pending_activations.json"):
    with open("pending_activations.json", "w") as f:
        json.dump([], f)

def save_users_json():
    with open("users.json", "w") as f:
        json.dump(users, f, default=str)

def save_logs_json():
    with open("login_logs.json", "w") as f:
        json.dump(login_logs, f, default=str)

def load_users():
    try:
        with open("users.json", "r") as f:
            return json.load(f)
    except Exception:
        return {}

def load_logs():
    try:
        with open("login_logs.json", "r") as f:
            return json.load(f)
    except Exception:
        return []

def load_history():
    try:
        with open("drum_history.json", "r") as f:
            data = json.load(f)
        if "daily"   not in data: data["daily"]   = {}
        if "monthly" not in data: data["monthly"] = {}
        if "yearly"  not in data: data["yearly"]  = {}
        return data
    except Exception:
        return {"daily": {}, "monthly": {}, "yearly": {}}

def save_history(data):
    try:
        with open("drum_history.json", "w") as f:
            json.dump(data, f, default=str)
    except Exception as e:
        print(f"[WARN] Gagal menyimpan drum_history.json: {e}")

def load_pending_activations():
    try:
        with open("pending_activations.json", "r") as f:
            return json.load(f)
    except Exception:
        return []

def save_pending_activation(token, email_to, link):
    """Simpan link aktivasi yang gagal dikirim ke file."""
    pendings = load_pending_activations()
    pendings.append({
        "token": token,
        "email": email_to,
        "link": link,
        "time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    })
    try:
        with open("pending_activations.json", "w") as f:
            json.dump(pendings, f, default=str)
    except Exception:
        pass

users = load_users()
login_logs = load_logs()

# ================= HOME =================
@app.route("/")
def home():
    return render_template("index.html")

# ================= SIGNUP =================
@app.route("/signup", methods=["POST"])
def signup():
    data = request.json

    token  = str(uuid.uuid4())
    expire = datetime.datetime.now() + datetime.timedelta(hours=24)

    users[token] = {
        "data":     data,
        "expire":   str(expire),
        "active":   False,
        "approved": None
    }

    save_users_json()

    with db_lock:
        cursor.execute("INSERT INTO users VALUES (?, ?, ?, ?, ?, ?)",
                       (token, data["nip"], data["email"], data["password"], 0, None))
        conn.commit()

    # Gunakan request.url_root agar link aktivasi selalu otomatis 
    # mengikuti IP (Raspberry Pi) yang sedang digunakan untuk mengakses web
    base_url = request.url_root.rstrip('/')
    link = f"{base_url}/activate/{token}"

    # Kirim email langsung dengan sinkron agar user tahu jika gagal (karena raspi offline)
    try:
        send_email(data["email"], token, base_url)
        return jsonify({
            "success": True,
            "message": "Pendaftaran berhasil! Email aktivasi telah dikirim, silakan cek email Anda."
        })
    except Exception as e:
        print(f"[ERROR EMAIL] GAGAL kirim ke {data['email']}")
        print(f"[ERROR EMAIL] Tipe error  : {type(e).__name__}")
        print(f"[ERROR EMAIL] Detail      : {e}")
        print(f"[ERROR EMAIL] Kemungkinan : Raspi tidak ada akses internet atau SMTP timeout")
        print(f"")
        print(f"{'='*60}")
        print(f"  [LINK AKTIVASI MANUAL] Salin link ini dan buka di browser:")
        print(f"  {link}")
        print(f"{'='*60}")
        # Simpan link aktivasi yang gagal ke file agar admin bisa bantu aktivasi
        save_pending_activation(token, data["email"], link)
        return jsonify({
            "success": True,
            "message": "Pendaftaran berhasil disimpan, namun Raspberry Pi tidak dapat mengirim email otomatis (koneksi offline/timeout). Harap lapor ke Admin untuk meminta link aktivasi."
        })

# ================= AKTIVASI =================
@app.route("/activate/<token>")
def activate(token):
    user = users.get(token)
    if not user:
        fresh = load_users()
        user = fresh.get(token)
        if user:
            users[token] = user

    if not user:
        return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Token Tidak Valid</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#0d1526;border:1px solid rgba(239,68,68,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:420px;width:90%}
.icon{font-size:48px;margin-bottom:16px}.title{color:#ef4444;font-size:22px;
  font-weight:700;margin-bottom:8px}.msg{color:#94a3b8;font-size:14px}
</style></head><body>
<div class="box">
  <div class="icon">❌</div>
  <div class="title">Token Tidak Valid</div>
  <div class="msg">Link aktivasi sudah kadaluarsa atau tidak valid.<br>Silakan daftar ulang.</div>
</div></body></html>"""), 404

    if user.get("active"):
        return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Sudah Aktif</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#0d1526;border:1px solid rgba(56,189,248,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:420px;width:90%}
.icon{font-size:48px;margin-bottom:16px}.title{color:#38bdf8;font-size:22px;
  font-weight:700;margin-bottom:8px}.msg{color:#94a3b8;font-size:14px}
</style></head><body>
<div class="box">
  <div class="icon">ℹ️</div>
  <div class="title">Sudah Diaktivasi</div>
  <div class="msg">Akun Anda sudah aktif sebelumnya.<br>Menunggu persetujuan admin.</div>
</div></body></html>""")

    user["active"] = True
    users[token] = user
    save_users_json()

    with db_lock:
        cursor.execute("UPDATE users SET active=1 WHERE token=?", (token,))
        conn.commit()

    # Hapus dari pending_activations jika ada
    try:
        pendings = load_pending_activations()
        pendings = [p for p in pendings if p.get("token") != token]
        with open("pending_activations.json", "w") as f:
            json.dump(pendings, f, default=str)
    except Exception:
        pass

    base_url = get_server_base_url()

    def _send_admin_email():
        try:
            send_email_admin(user["data"]["email"], token, base_url)
        except Exception as e:
            print(f"[ERROR EMAIL ADMIN] {e}")
            approve_url = f"{base_url}/admin/approve/{token}"
            reject_url  = f"{base_url}/admin/reject/{token}"
            print(f"[APPROVE] {approve_url}")
            print(f"[REJECT]  {reject_url}")

    threading.Thread(target=_send_admin_email, daemon=True).start()

    nama = user["data"].get("nama", "-")
    email_user = user["data"].get("email", "-")
    return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Aktivasi Berhasil</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px}
.box{background:#0d1526;border:1px solid rgba(34,197,94,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:420px;width:100%}
.icon{font-size:56px;margin-bottom:16px}
.title{color:#22c55e;font-size:24px;font-weight:700;margin-bottom:8px}
.msg{color:#94a3b8;font-size:14px;line-height:1.6}
.badge{background:rgba(34,197,94,0.1);border:1px solid rgba(34,197,94,0.3);
  border-radius:8px;padding:12px 16px;margin:16px 0;font-size:13px;color:#4ade80}
hr{border:none;border-top:1px solid rgba(255,255,255,0.08);margin:16px 0}
.note{color:#64748b;font-size:12px}
</style></head><body>
<div class="box">
  <div class="icon">✅</div>
  <div class="title">Aktivasi Berhasil!</div>
  <div class="badge">👤 {{ nama }}<br>📧 {{ email_user }}</div>
  <div class="msg">Akun Anda telah diaktivasi.<br>Admin akan segera memverifikasi dan menyetujui akun Anda.</div>
  <hr>
  <div class="note">🔔 Notifikasi persetujuan akan dikirim ke email Anda.</div>
</div></body></html>""", nama=nama, email_user=email_user)

# ================= LOGIN =================
@app.route("/login", methods=["POST"])
def login():
    data = request.json

    for u in users.values():

        if (
            u["active"] and
            u["approved"] is False and
            u["data"]["nip"] == data["nip"]
        ):
            return jsonify({
                "success": False,
                "message": "Anda tidak diizinkan masuk"
            })

        if (
            u["active"] and
            u["approved"] is True and
            u["data"]["nip"] == data["nip"] and
            u["data"]["password"] == data["password"]
        ):
            log = {
                "nip":   data["nip"],
                "email": u["data"]["email"],
                "time":  datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }

            login_logs.append(log)
            save_logs_json()

            with db_lock:
                cursor.execute("INSERT INTO login_logs VALUES (?, ?, ?)",
                               (log["nip"], log["email"], log["time"]))
                conn.commit()

            return jsonify({"success": True})

    return jsonify({
        "success": False,
        "message": "NIP atau password salah, atau akun belum disetujui"
    })

# ================= USERS =================
@app.route("/users")
def users_list():
    return jsonify([
        {
            "nip":      u["data"]["nip"],
            "active":   u["active"],
            "approved": u["approved"]
        } for u in users.values()
    ])

# ================= USERS FULL =================
@app.route("/users-full")
def users_full():
    return jsonify([
        {
            "nip":      u["data"]["nip"],
            "token":    token,
            "active":   u["active"],
            "approved": u["approved"]
        } for token, u in users.items()
    ])

# ================= DELETE USER =================
@app.route("/admin/delete/<token>")
def delete_user(token):
    user = users.get(token)

    if not user:
        return "User tidak ditemukan"

    del users[token]
    save_users_json()

    with db_lock:
        cursor.execute("DELETE FROM users WHERE token=?", (token,))
        conn.commit()

    return "User berhasil dihapus"

# ================= LOGIN LOG =================
@app.route("/login-logs")
def logs():
    return jsonify(login_logs)

# ================= PENDING ACTIVATIONS (Admin Helper) =================
@app.route("/admin/pending")
def admin_pending():
    """Tampilkan daftar link aktivasi yang gagal dikirim via email."""
    pendings = load_pending_activations()
    if not pendings:
        return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pending Activations</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#0d1526;border:1px solid rgba(56,189,248,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:500px;width:90%}
.title{color:#38bdf8;font-size:20px;font-weight:700;margin-bottom:8px}
.msg{color:#94a3b8;font-size:14px}
</style></head><body>
<div class="box">
  <div class="title">✅ Tidak Ada Link Aktivasi Pending</div>
  <div class="msg">Semua email aktivasi berhasil terkirim atau belum ada pendaftaran baru.</div>
</div></body></html>""")

    rows = ""
    for p in pendings:
        rows += f"""
        <tr>
          <td style="padding:10px 12px;border-bottom:1px solid rgba(255,255,255,0.08)">{p.get('email','—')}</td>
          <td style="padding:10px 12px;border-bottom:1px solid rgba(255,255,255,0.08)">{p.get('time','—')}</td>
          <td style="padding:10px 12px;border-bottom:1px solid rgba(255,255,255,0.08)">
            <a href="{p.get('link','#')}" target="_blank"
               style="color:#38bdf8;word-break:break-all;font-size:12px">{p.get('link','—')}</a>
          </td>
        </tr>"""

    return render_template_string(f"""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Pending Activations</title>
<style>
body{{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;margin:0;padding:24px}}
h1{{color:#f59e0b;font-size:20px;margin-bottom:20px}}
table{{width:100%;border-collapse:collapse;background:#0d1526;border-radius:12px;overflow:hidden}}
th{{background:#1e293b;padding:12px;text-align:left;color:#94a3b8;font-size:13px}}
td{{color:#e2e8f0;font-size:13px}}
a{{color:#38bdf8}}
</style></head><body>
<h1>🔗 Link Aktivasi Pending ({len(pendings)} item)</h1>
<p style="color:#94a3b8;font-size:13px;margin-bottom:16px">
  Link ini gagal dikirim via email. Kirim manual ke pengguna yang bersangkutan.
</p>
<table>
  <thead><tr>
    <th>Email</th><th>Waktu Daftar</th><th>Link Aktivasi</th>
  </tr></thead>
  <tbody>{rows}</tbody>
</table>
</body></html>""")

# ================= EMAIL =================
SMTP_USER = "drumcountersystem@gmail.com"
SMTP_PASS = "nssxhpktjurqfmej"

def send_email(to, token, base_url):
    """Kirim email aktivasi ke user — format HTML agar link bisa diklik dari HP."""
    link = f"{base_url}/activate/{token}"
    print(f"[EMAIL] Mengirim aktivasi ke {to}")
    print(f"[LINK AKTIVASI] {link}")

    msg = MIMEMultipart("alternative")
    msg["Subject"] = "\U0001f6e2\ufe0f Aktivasi Akun — Drum Counter System Pertamina BPG"
    msg["From"]    = f"Drum Counter System <{SMTP_USER}>"
    msg["To"]      = to

    text = (
        f"Halo,\n\n"
        f"Terima kasih telah mendaftar di Drum Counter System Pertamina BPG.\n\n"
        f"Klik link berikut untuk mengaktivasi akun Anda:\n{link}\n\n"
        f"Atau copy link di atas dan buka di browser HP/laptop Anda.\n\n"
        f"Link berlaku selama 24 jam.\n\n"
        f"Pertamina · BPG · Drum Counter System"
    )

    html = f"""
<html><body style="margin:0;padding:0;background:#f0f4f8;font-family:Arial,Helvetica,sans-serif">
<table width="100%" cellpadding="0" cellspacing="0" style="background:#f0f4f8;padding:32px 16px">
  <tr><td align="center">
    <table width="480" cellpadding="0" cellspacing="0"
           style="background:#ffffff;border-radius:16px;overflow:hidden;
                  box-shadow:0 4px 24px rgba(0,0,0,0.10)">
      <tr><td style="background:linear-gradient(135deg,#0ea5e9,#6366f1);
                     padding:28px 32px;text-align:center">
        <div style="font-size:32px">🛢️</div>
        <div style="color:#ffffff;font-size:20px;font-weight:700;margin-top:8px">Drum Counter System</div>
        <div style="color:rgba(255,255,255,0.75);font-size:12px;margin-top:2px;letter-spacing:1.5px">PERTAMINA &middot; BPG</div>
      </td></tr>
      <tr><td style="padding:32px">
        <p style="color:#1e293b;font-size:18px;font-weight:700;margin:0 0 8px">Aktivasi Akun Anda</p>
        <p style="color:#64748b;font-size:14px;line-height:1.6;margin:0 0 24px">
          Terima kasih telah mendaftar. Klik tombol di bawah untuk mengaktivasi akun Anda.
        </p>
        <div style="text-align:center;margin:24px 0">
          <a href="{link}" target="_blank"
             style="display:inline-block;padding:16px 40px;
                    background:linear-gradient(135deg,#0ea5e9,#6366f1);
                    color:#ffffff;text-decoration:none;border-radius:12px;
                    font-size:16px;font-weight:700;letter-spacing:0.5px">
            &#x2705; AKTIVASI AKUN
          </a>
        </div>
        <p style="color:#94a3b8;font-size:12px;text-align:center;margin:0 0 8px">
          Jika tombol tidak bisa diklik, copy link berikut:
        </p>
        <div style="background:#f1f5f9;border-radius:8px;padding:12px;word-break:break-all;
                    font-size:12px;color:#0ea5e9;text-align:center">{link}</div>
        <p style="color:#94a3b8;font-size:12px;text-align:center;margin:16px 0 0">
          Link berlaku selama <strong>24 jam</strong>.
        </p>
      </td></tr>
      <tr><td style="background:#f8fafc;padding:16px 32px;text-align:center;
                     border-top:1px solid #e2e8f0">
        <p style="color:#94a3b8;font-size:11px;margin:0">
          Pertamina &middot; BPG &middot; Drum Counter System<br>
          Jika Anda tidak mendaftar, abaikan email ini.
        </p>
      </td></tr>
    </table>
  </td></tr>
</table>
</body></html>"""

    msg.attach(MIMEText(text, "plain", "utf-8"))
    msg.attach(MIMEText(html, "html", "utf-8"))

    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=7) as s:
        s.login(SMTP_USER, SMTP_PASS)
        s.send_message(msg)
    print(f"[EMAIL] ✔ Berhasil dikirim ke {to}")


def send_email_admin(user_email, token, base_url):
    """Kirim notifikasi persetujuan akun ke admin — format HTML dengan tombol Setujui/Tolak."""
    approve_link = f"{base_url}/admin/approve/{token}"
    reject_link  = f"{base_url}/admin/reject/{token}"
    print(f"[EMAIL ADMIN] Mengirim notifikasi persetujuan akun: {user_email}")
    print(f"[APPROVE] {approve_link}")
    print(f"[REJECT]  {reject_link}")

    msg = MIMEMultipart("alternative")
    msg["Subject"] = "🔔 Persetujuan Akun Baru – Drum Counter System"
    msg["From"]    = f"Drum Counter System <{SMTP_USER}>"
    msg["To"]      = SMTP_USER

    text = (
        f"Ada akun baru yang perlu disetujui:\nEmail: {user_email}\n\n"
        f"SETUJUI: {approve_link}\n\nTOLAK: {reject_link}"
    )

    html = f"""
<html><body style="margin:0;padding:0;background:#f0f4f8;font-family:Arial,Helvetica,sans-serif">
<table width="100%" cellpadding="0" cellspacing="0" style="background:#f0f4f8;padding:32px 16px">
  <tr><td align="center">
    <table width="480" cellpadding="0" cellspacing="0"
           style="background:#ffffff;border-radius:16px;overflow:hidden;
                  box-shadow:0 4px 24px rgba(0,0,0,0.10)">
      <tr><td style="background:linear-gradient(135deg,#f59e0b,#ef4444);
                     padding:28px 32px;text-align:center">
        <div style="font-size:32px">🔔</div>
        <div style="color:#ffffff;font-size:20px;font-weight:700;margin-top:8px">Persetujuan Akun Baru</div>
        <div style="color:rgba(255,255,255,0.8);font-size:12px;margin-top:2px">DRUM COUNTER SYSTEM &middot; ADMIN</div>
      </td></tr>
      <tr><td style="padding:32px">
        <p style="color:#1e293b;font-size:15px;margin:0 0 8px">
          Ada pendaftaran akun baru yang menunggu persetujuan Anda:
        </p>
        <div style="background:#f1f5f9;border-radius:8px;padding:14px 16px;margin:16px 0">
          <div style="font-size:13px;color:#64748b">Email Pendaftar:</div>
          <div style="font-size:15px;font-weight:600;color:#1e293b;margin-top:2px">{user_email}</div>
        </div>
        <table width="100%" cellpadding="0" cellspacing="0" style="margin:24px 0">
          <tr>
            <td width="48%" style="text-align:center">
              <a href="{approve_link}" target="_blank"
                 style="display:inline-block;padding:14px 24px;
                        background:#22c55e;color:#ffffff;
                        text-decoration:none;border-radius:10px;
                        font-size:15px;font-weight:700">
                &#x2705; SETUJUI
              </a>
            </td>
            <td width="4%"></td>
            <td width="48%" style="text-align:center">
              <a href="{reject_link}" target="_blank"
                 style="display:inline-block;padding:14px 24px;
                        background:#ef4444;color:#ffffff;
                        text-decoration:none;border-radius:10px;
                        font-size:15px;font-weight:700">
                &#x274c; TOLAK
              </a>
            </td>
          </tr>
        </table>
        <p style="color:#94a3b8;font-size:12px;text-align:center;margin:0">
          Klik tombol di atas untuk menyetujui atau menolak pendaftaran.
        </p>
      </td></tr>
      <tr><td style="background:#f8fafc;padding:14px 32px;text-align:center;
                     border-top:1px solid #e2e8f0">
        <p style="color:#94a3b8;font-size:11px;margin:0">
          Pertamina &middot; BPG &middot; Drum Counter System
        </p>
      </td></tr>
    </table>
  </td></tr>
</table>
</body></html>"""

    msg.attach(MIMEText(text, "plain", "utf-8"))
    msg.attach(MIMEText(html, "html", "utf-8"))

    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=7) as s:
        s.login(SMTP_USER, SMTP_PASS)
        s.send_message(msg)
    print(f"[EMAIL ADMIN] ✔ Notifikasi persetujuan terkirim")

# ================= ADMIN APPROVE/REJECT HTML RESPONSE =================
@app.route("/admin/approve/<token>")
def approve(token):
    user = users.get(token)
    if not user:
        fresh = load_users()
        user = fresh.get(token)
        if user:
            users[token] = user
    if not user:
        return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>User Tidak Ditemukan</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#0d1526;border:1px solid rgba(239,68,68,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:360px;width:90%}
.icon{font-size:48px}.title{color:#ef4444;font-size:20px;font-weight:700;margin:12px 0 8px}
.msg{color:#94a3b8;font-size:14px}</style></head><body>
<div class="box"><div class="icon">⚠️</div>
<div class="title">User Tidak Ditemukan</div>
<div class="msg">Token tidak valid atau sudah kadaluarsa.</div>
</div></body></html>"""), 404

    user["approved"] = True
    users[token] = user
    save_users_json()

    with db_lock:
        cursor.execute("UPDATE users SET approved=1 WHERE token=?", (token,))
        conn.commit()

    nama = user["data"].get("nama", "-")
    nip  = user["data"].get("nip", "-")
    return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Akun Disetujui</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px}
.box{background:#0d1526;border:1px solid rgba(34,197,94,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:380px;width:100%}
.icon{font-size:56px}.title{color:#22c55e;font-size:22px;font-weight:700;margin:12px 0 8px}
.badge{background:rgba(34,197,94,0.1);border:1px solid rgba(34,197,94,0.3);
  border-radius:8px;padding:12px;margin:12px 0;font-size:13px;color:#4ade80}
.msg{color:#94a3b8;font-size:14px;line-height:1.6}
</style></head><body>
<div class="box">
  <div class="icon">✅</div>
  <div class="title">Akun Disetujui!</div>
  <div class="badge">👤 {{ nama }} &nbsp;|&nbsp; NIP: {{ nip }}</div>
  <div class="msg">Akun telah berhasil <strong style="color:#22c55e">disetujui</strong>.<br>User sudah bisa login ke sistem.</div>
</div></body></html>""", nama=nama, nip=nip)

@app.route("/admin/reject/<token>")
def reject(token):
    user = users.get(token)
    if not user:
        fresh = load_users()
        user = fresh.get(token)
        if user:
            users[token] = user
    if not user:
        return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>User Tidak Ditemukan</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0}
.box{background:#0d1526;border:1px solid rgba(239,68,68,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:360px;width:90%}
.icon{font-size:48px}.title{color:#ef4444;font-size:20px;font-weight:700;margin:12px 0 8px}
.msg{color:#94a3b8;font-size:14px}</style></head><body>
<div class="box"><div class="icon">⚠️</div>
<div class="title">User Tidak Ditemukan</div>
<div class="msg">Token tidak valid atau sudah kadaluarsa.</div>
</div></body></html>"""), 404

    user["approved"] = False
    users[token] = user
    save_users_json()

    with db_lock:
        cursor.execute("UPDATE users SET approved=0 WHERE token=?", (token,))
        conn.commit()

    nama = user["data"].get("nama", "-")
    nip  = user["data"].get("nip", "-")
    return render_template_string("""
<!DOCTYPE html><html lang="id"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Akun Ditolak</title>
<style>body{font-family:Arial,sans-serif;background:#020817;color:#e2e8f0;
  display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;padding:20px}
.box{background:#0d1526;border:1px solid rgba(239,68,68,0.3);border-radius:16px;
  padding:40px;text-align:center;max-width:380px;width:100%}
.icon{font-size:56px}.title{color:#ef4444;font-size:22px;font-weight:700;margin:12px 0 8px}
.badge{background:rgba(239,68,68,0.1);border:1px solid rgba(239,68,68,0.3);
  border-radius:8px;padding:12px;margin:12px 0;font-size:13px;color:#fca5a5}
.msg{color:#94a3b8;font-size:14px;line-height:1.6}
</style></head><body>
<div class="box">
  <div class="icon">❌</div>
  <div class="title">Akun Ditolak</div>
  <div class="badge">👤 {{ nama }} &nbsp;|&nbsp; NIP: {{ nip }}</div>
  <div class="msg">Akun telah <strong style="color:#ef4444">ditolak</strong>.<br>User tidak diizinkan mengakses sistem.</div>
</div></body></html>""", nama=nama, nip=nip)

# ================= ADMIN DASHBOARD =================
@app.route("/admin")
def admin_page():
    return render_template("admin.html")

# ================= ADMIN LOGIN API =================
ADMIN_USERNAME = "Pertamina-BPG"
ADMIN_PASSWORD = "10121957"

@app.route("/admin-login", methods=["POST"])
def admin_login():
    data = request.json
    if data.get("username") == ADMIN_USERNAME and data.get("password") == ADMIN_PASSWORD:
        return jsonify({"success": True})
    return jsonify({"success": False, "message": "Username atau password salah"})

# ================= SERVER STATUS =================
@app.route("/server-status")
def server_status():
    now = datetime.datetime.now()
    hour = now.hour
    minute = now.minute
    time_val = hour * 100 + minute
    online = (800 <= time_val <= 1500)
    return jsonify({
        "online": online,
        "status": "ONLINE" if online else "OFFLINE",
        "time": now.strftime("%H:%M:%S")
    })

# ================= DRUM COUNT REALTIME =================
drum_data = {
    "daily":     0,
    "monthly":   0,
    "yearly":    0,
    "last_year": datetime.datetime.now().year
}

def _save_yearly_history_if_needed(year):
    """Simpan histori tahunan jika tahun berganti."""
    history = load_history()
    year_key = str(year)
    if year_key not in history["yearly"]:
        history["yearly"][year_key] = drum_data.get("yearly", 0)
        save_history(history)

@app.route("/update-count", methods=["POST"])
def update_count():
    """Endpoint untuk menerima update dari detektor (kamera)"""
    global drum_data
    data = request.json
    daily   = data.get("daily", 0)
    monthly = data.get("monthly", 0)
    yearly  = data.get("yearly", drum_data.get("yearly", 0))

    now = datetime.datetime.now()
    current_year = now.year

    old_daily   = drum_data.get("daily", 0)
    old_monthly = drum_data.get("monthly", 0)
    old_yearly  = drum_data.get("yearly", 0)

    if current_year != drum_data.get("last_year", current_year):
        _save_yearly_history_if_needed(drum_data["last_year"])
        drum_data["daily"]     = 0
        drum_data["monthly"]   = 0
        drum_data["yearly"]    = 0
        drum_data["last_year"] = current_year
    else:
        drum_data["daily"]     = daily
        drum_data["monthly"]   = monthly
        drum_data["yearly"]    = yearly
        drum_data["last_year"] = current_year

    notify_sse_clients({
        "daily":   drum_data["daily"],
        "monthly": drum_data["monthly"],
        "yearly":  drum_data["yearly"]
    })

    if (drum_data["daily"]   != old_daily or
        drum_data["monthly"] != old_monthly or
        drum_data["yearly"]  != old_yearly):
        date_key  = now.strftime("%Y-%m-%d")
        month_key = now.strftime("%Y-%m")
        d_val = drum_data["daily"]
        m_val = drum_data["monthly"]
        
        def save_bg():
            with db_lock:
                history = load_history()
                history["daily"][date_key]    = d_val
                history["monthly"][month_key] = m_val
                save_history(history)
        threading.Thread(target=save_bg, daemon=True).start()

    return jsonify({"success": True})

@app.route("/drum-data")
def drum_data_get():
    """Endpoint untuk web polling data realtime"""
    global drum_data
    now = datetime.datetime.now()
    current_year = now.year

    if current_year != drum_data.get("last_year", current_year):
        _save_yearly_history_if_needed(drum_data["last_year"])
        drum_data["daily"]     = 0
        drum_data["monthly"]   = 0
        drum_data["yearly"]    = 0
        drum_data["last_year"] = current_year

    return jsonify(drum_data)

@app.route("/drum-history")
def drum_history():
    """Endpoint untuk mendapatkan histori rekap drum"""
    history = load_history()
    return jsonify(history)

@app.route("/reset-count", methods=["POST"])
def reset_count():
    """Reset hitungan daily, monthly, dan yearly (manual via tombol Reset)"""
    global drum_data
    now = datetime.datetime.now()
    history = load_history()
    date_key  = now.strftime("%Y-%m-%d")
    month_key = now.strftime("%Y-%m")

    for key in list(history["daily"].keys()):
        history["daily"][key] = 0
    for key in list(history["monthly"].keys()):
        history["monthly"][key] = 0
    history["daily"][date_key]    = 0
    history["monthly"][month_key] = 0
    save_history(history)

    drum_data["daily"]   = 0
    drum_data["monthly"] = 0
    drum_data["yearly"]  = 0

    with open("reset.flag", "w") as f:
        f.write(now.strftime("%Y-%m-%d %H:%M:%S"))

    if os.path.exists("drum_counts.json"):
        try:
            with open("drum_counts.json", "r") as f:
                counts = json.load(f)
            counts["daily"]   = 0
            counts["monthly"] = 0
            counts["yearly"]  = 0
            with open("drum_counts.json", "w") as f:
                json.dump(counts, f)
        except Exception as e:
            print(f"[WARN] Gagal update drum_counts.json: {e}")

    return jsonify({"success": True, "message": "Hitungan berhasil direset"})

# ================= AUTO-LAUNCH DETECTOR =================
def _read_output(proc):
    """Baca stdout detector.py di thread terpisah (non-blocking)."""
    try:
        for line in iter(proc.stdout.readline, b""):
            try:
                print("[DET] " + line.decode("utf-8", errors="replace").rstrip())
            except Exception:
                pass
    except Exception:
        pass

def _launch_detector():
    """Jalankan detector.py secara otomatis di background dengan auto-restart."""
    import platform
    _time_module.sleep(3)

    detector_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "detector.py")
    if not os.path.exists(detector_path):
        print("[DETECTOR] WARN: detector.py tidak ditemukan, tidak diluncurkan.")
        return

    python_exec = sys.executable
    is_linux    = platform.system() == "Linux"
    mode_label  = "HEADLESS (SSH/Raspi)" if is_linux else "GUI (jendela kamera terbuka)"
    print(f"\n[DETECTOR] Meluncurkan detector.py...")
    print(f"[DETECTOR] Interpreter : {python_exec}")
    print(f"[DETECTOR] Path        : {detector_path}")
    print(f"[DETECTOR] Mode        : {mode_label}\n")

    restart_count = 0
    MAX_RESTARTS  = 10  # batas restart agar tidak loop tak terbatas jika fatal error

    while restart_count < MAX_RESTARTS:
        try:
            env = os.environ.copy()

            if is_linux:
                env["DISPLAY"]            = ""
                env["DETECTOR_HEADLESS"]  = "1"
            else:
                env.pop("DETECTOR_HEADLESS", None)

            if is_linux:
                proc = subprocess.Popen(
                    [python_exec, detector_path],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    env=env,
                    cwd=os.path.dirname(os.path.abspath(__file__))
                )
                # Baca output di thread terpisah agar tidak blocking
                reader = threading.Thread(target=_read_output, args=(proc,), daemon=True)
                reader.start()
                proc.wait()
                reader.join(timeout=2)
            else:
                proc = subprocess.Popen(
                    [python_exec, detector_path],
                    env=env,
                    cwd=os.path.dirname(os.path.abspath(__file__))
                )
                proc.wait()

            exit_code = proc.returncode
            print(f"[DETECTOR] Proses detector.py berhenti (exit code: {exit_code}).")

            # Set status kamera ke tidak aktif saat detector berhenti
            _camera_status["running"] = False

            restart_count += 1
            if restart_count < MAX_RESTARTS:
                wait_sec = min(5 * restart_count, 30)  # backoff: 5s, 10s, 15s, ... max 30s
                print(f"[DETECTOR] Restart ke-{restart_count}/{MAX_RESTARTS} dalam {wait_sec} detik...")
                _time_module.sleep(wait_sec)
            else:
                print(f"[DETECTOR] Batas restart ({MAX_RESTARTS}x) tercapai. Detektor tidak dijalankan ulang.")

        except Exception as e:
            print(f"[DETECTOR] ERROR saat meluncurkan detector.py: {e}")
            _time_module.sleep(10)
            restart_count += 1

# ================= RUN =================
if __name__ == "__main__":
    server_ip = get_server_base_url()
    print(f"\n{'='*60}")
    print(f"  Server berjalan di: {server_ip}")
    print(f"  Akses dari HP/perangkat lain: {server_ip}")
    print(f"  Link Aktivasi Pending: {server_ip}/admin/pending")
    print(f"{'='*60}\n")

    detector_thread = threading.Thread(target=_launch_detector, daemon=True)
    detector_thread.start()
    print("[APP] detector.py akan otomatis diluncurkan dalam 3 detik...")

    app.run(host="0.0.0.0", port=5000, debug=False, threaded=True)
