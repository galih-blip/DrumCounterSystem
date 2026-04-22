import cv2
import requests
import json
import os
import datetime
import time
import threading
import queue
import numpy as np
import platform
from ultralytics import YOLO

# ============================================================
# KONFIGURASI — Sesuaikan seperlunya
# ============================================================
MODEL_PATH       = "best.pt"
SERVER_URL       = "http://localhost:5000"
CAMERA_INDEX     = 1           # ← Di Windows: ganti jika perlu. Di Linux/Raspi: auto-deteksi
CONFIDENCE       = 0.40
SEND_INTERVAL    = 0.3   # Heartbeat interval (detik)
RESET_FLAG_FILE  = "reset.flag"

# ── Garis Hitung ──────────────────────────────────────────
LINE_AXIS  = "y"
LINE_RATIO = 0.5

# ── Tracker ────────────────────────────────────────────────
TRACKER_MAX_DIST = 200
MIN_FRAMES       = 2
MIN_MOVEMENT     = 25

# ── Performa YOLO ──────────────────────────────────────────
INFER_SIZE   = 320
FRAME_SKIP   = 0
USE_GPU      = True

# ── Frame streaming ke web ─────────────────────────────────
LATEST_FRAME_FILE    = "latest_frame.jpg"   # File shared dengan Flask
FRAME_SEND_INTERVAL  = 0.08   # ~12 fps untuk web view
# ============================================================

# Mode HEADLESS: aktif saat dijalankan via SSH tanpa display
HEADLESS = os.environ.get("DETECTOR_HEADLESS", "0") == "1"

COUNTS_FILE = "drum_counts.json"

IS_LINUX = platform.system() == "Linux"

# ============================================================
# BUKA KAMERA
# ============================================================
def buka_kamera(index):
    """
    Buka kamera dengan backend yang sesuai OS.
    Di Linux/Raspi: V4L2. Di Windows: DSHOW/MSMF.
    """
    if IS_LINUX:
        backends = [
            ("CAP_V4L2", cv2.CAP_V4L2),
            ("Auto",     None),
        ]
    else:
        backends = [
            ("CAP_DSHOW", cv2.CAP_DSHOW),
            ("CAP_MSMF",  cv2.CAP_MSMF),
            ("Auto",      None),
        ]

    for bname, backend in backends:
        try:
            print(f"[CAM] Mencoba index={index} backend={bname} ...")
            if backend is None:
                cap = cv2.VideoCapture(index)
            else:
                cap = cv2.VideoCapture(index, backend)

            if not cap.isOpened():
                print(f"       → Tidak bisa dibuka")
                cap.release()
                continue

            # Paksa codec MJPEG
            cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
            cap.set(cv2.CAP_PROP_FRAME_WIDTH,  640)
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
            cap.set(cv2.CAP_PROP_BUFFERSIZE,   1)
            cap.set(cv2.CAP_PROP_FPS,          30)

            time.sleep(1.0)

            # Flush 40 frame agar buffer bersih
            ok_count = 0
            for _ in range(40):
                ret, frame = cap.read()
                if ret and frame is not None and np.mean(frame) > 5:
                    ok_count += 1

            ret, frame = cap.read()
            if ret and frame is not None:
                mean_val = np.mean(frame)
                print(f"       → Berhasil! mean={mean_val:.1f}, ok={ok_count}/40")
                if mean_val < 5:
                    print(f"       → Frame masih HITAM, coba backend lain...")
                    cap.release()
                    continue
                print(f"[CAM] ✔ Kamera OK! index={index}, backend={bname}")
                return cap, bname
            else:
                print(f"       → Gagal baca frame")
                cap.release()

        except Exception as e:
            print(f"       → Error: {e}")

    return None, None


# ============================================================
# AUTO-DETEKSI INDEX KAMERA DI LINUX (Raspi)
# ============================================================
def cari_kamera_linux():
    """
    Scan /dev/video0..4 untuk menemukan device yang bisa baca frame.
    """
    if not IS_LINUX:
        return CAMERA_INDEX

    print("[CAM] Linux terdeteksi — auto-scan kamera di /dev/video0..4 ...")
    for idx in range(5):
        try:
            cap = cv2.VideoCapture(idx, cv2.CAP_V4L2)
            if not cap.isOpened():
                cap.release()
                continue
            ret, frame = cap.read()
            cap.release()
            if ret and frame is not None and frame.size > 0:
                print(f"[CAM] Kamera ditemukan di index={idx} (/dev/video{idx})")
                return idx
            else:
                print(f"[CAM] /dev/video{idx} terbuka tapi tidak bisa baca frame")
        except Exception as e:
            print(f"[CAM] /dev/video{idx} error: {e}")

    print("[CAM] WARN: Tidak ada kamera ditemukan, fallback ke index 0")
    return 0


# ============================================================
# DATA COUNT
# ============================================================
def load_counts():
    today = datetime.date.today()
    if os.path.exists(COUNTS_FILE):
        with open(COUNTS_FILE, "r") as f:
            data = json.load(f)
        if data.get("last_date") != str(today):
            print(f"[INFO] Hari baru — reset harian ({data['daily']} drum kemarin)")
            data["daily"]     = 0
            data["last_date"] = str(today)
        if data.get("last_month") != today.month:
            print("[INFO] Bulan baru — reset bulanan")
            data["monthly"]    = 0
            data["last_month"] = today.month
        if data.get("last_year") != today.year:
            print(f"[INFO] Tahun baru — reset tahunan")
            data["yearly"]    = 0
            data["last_year"] = today.year
        return data
    return {
        "daily": 0, "monthly": 0, "yearly": 0,
        "last_date": str(today), "last_month": today.month, "last_year": today.year
    }

def save_counts(data):
    with open(COUNTS_FILE, "w") as f:
        json.dump(data, f)

def check_reset_flag(counts):
    if os.path.exists(RESET_FLAG_FILE):
        try:
            os.remove(RESET_FLAG_FILE)
            counts["daily"]   = 0
            counts["monthly"] = 0
            counts["yearly"]  = 0
            save_counts(counts)
            print("[INFO] ✔ Reset dari web — daily, monthly & yearly direset ke 0")
        except Exception as e:
            print(f"[WARN] Gagal proses reset flag: {e}")
    return counts


# ============================================================
# THREAD PENGIRIMAN KE SERVER (NON-BLOCKING)
# ============================================================
_send_queue = queue.Queue(maxsize=10)

def _sender_worker():
    while True:
        item = _send_queue.get()
        if item is None:
            break
        try:
            requests.post(SERVER_URL + "/update-count",
                          json={"daily": item[0], "monthly": item[1], "yearly": item[2],
                                "immediate": item[3]},
                          timeout=1.0)
        except Exception:
            pass
        _send_queue.task_done()

threading.Thread(target=_sender_worker, daemon=True).start()

def _send_immediate(d, m, y):
    try:
        requests.post(SERVER_URL + "/update-count",
                      json={"daily": d, "monthly": m, "yearly": y, "immediate": True},
                      timeout=1.0)
    except Exception:
        pass

def send_to_server(daily, monthly, yearly, immediate=False):
    """Kirim data ke server. immediate=True = prioritas tinggi."""
    if immediate:
        threading.Thread(target=_send_immediate, args=(daily, monthly, yearly), daemon=True).start()
    else:
        try:
            _send_queue.put_nowait((daily, monthly, yearly, immediate))
        except queue.Full:
            pass

def report_camera_status(index, backend, fps):
    """Laporkan status kamera ke Flask setelah berhasil dibuka."""
    try:
        requests.post(SERVER_URL + "/detector-status",
                      json={"running": True, "index": index, "backend": backend, "fps": fps},
                      timeout=2.0)
    except Exception:
        pass


# ============================================================
# THREAD PENGIRIMAN FRAME KE FLASK (NON-BLOCKING)
# ============================================================
_frame_queue = queue.Queue(maxsize=2)
_last_frame_send = [0.0]

def _frame_sender_worker():
    while True:
        item = _frame_queue.get()
        if item is None:
            break
        try:
            requests.post(SERVER_URL + "/push-frame",
                          data=item,
                          headers={"Content-Type": "image/jpeg"},
                          timeout=0.5)
        except Exception:
            pass
        _frame_queue.task_done()

threading.Thread(target=_frame_sender_worker, daemon=True).start()

def save_frame_to_file(frame_bgr):
    """
    Simpan frame ke latest_frame.jpg.
    Ini adalah mekanisme utama untuk live streaming ke web.
    Bekerja baik di headless (SSH) maupun GUI mode.
    """
    now = time.time()
    if now - _last_frame_send[0] < FRAME_SEND_INTERVAL:
        return
    _last_frame_send[0] = now
    try:
        small = cv2.resize(frame_bgr, (640, 480)) if frame_bgr.shape[1] > 640 else frame_bgr
        ret, buf = cv2.imencode(".jpg", small, [cv2.IMWRITE_JPEG_QUALITY, 75])
        if ret:
            # Tulis ke file sementara lalu rename (atomic write — cegah file corrupt)
            tmp_file = LATEST_FRAME_FILE + ".tmp"
            with open(tmp_file, "wb") as f:
                f.write(buf.tobytes())
            os.replace(tmp_file, LATEST_FRAME_FILE)  # atomic di Linux & Windows
    except Exception:
        pass

def send_frame_to_server(frame_bgr):
    """Kirim frame ke Flask via HTTP (tambahan, untuk sinkronisasi cepat jika headless)."""
    if not HEADLESS:
        return
    try:
        small = cv2.resize(frame_bgr, (640, 480)) if frame_bgr.shape[1] > 640 else frame_bgr
        ret, buf = cv2.imencode(".jpg", small, [cv2.IMWRITE_JPEG_QUALITY, 70])
        if ret:
            jpeg_bytes = buf.tobytes()
            try:
                while not _frame_queue.empty():
                    try: _frame_queue.get_nowait()
                    except: break
                _frame_queue.put_nowait(jpeg_bytes)
            except queue.Full:
                pass
    except Exception:
        pass


# ============================================================
# CENTROID TRACKER
# ============================================================
class CentroidTracker:
    def __init__(self, max_dist=200, max_disappeared=15):
        self.tracks  = {}
        self.disappeared = {}
        self.next_id = 0
        self.max_dist = max_dist
        self.max_disappeared = max_disappeared

    def update(self, detections):
        if len(detections) == 0:
            for tid in list(self.tracks.keys()):
                self.disappeared[tid] += 1
                if self.disappeared[tid] > self.max_disappeared:
                    del self.tracks[tid]
                    del self.disappeared[tid]
            return self.tracks

        matched_tracks = set()

        for (cx, cy) in detections:
            best_id   = None
            best_dist = self.max_dist

            for tid, info in self.tracks.items():
                if tid in matched_tracks:
                    continue
                tx, ty = info["centroid"]
                dist = np.hypot(cx - tx, cy - ty)
                if dist < best_dist:
                    best_dist = dist
                    best_id   = tid

            if best_id is not None:
                # Update jejak lama
                self.tracks[best_id]["prev"] = self.tracks[best_id]["centroid"]
                self.tracks[best_id]["centroid"] = (cx, cy)
                self.tracks[best_id]["frames"] += 1
                self.disappeared[best_id] = 0
                matched_tracks.add(best_id)
            else:
                # Buat ID baru
                self.tracks[self.next_id] = {
                    "centroid" : (cx, cy),
                    "prev"     : (cx, cy),
                    "first_pos": (cx, cy),
                    "frames"   : 1,
                    "counted"  : False
                }
                self.disappeared[self.next_id] = 0
                self.next_id += 1

        # Tambah waktu menghilang untuk yang tidak terdeteksi
        for tid in list(self.tracks.keys()):
            if tid not in matched_tracks:
                self.disappeared[tid] += 1
                if self.disappeared[tid] > self.max_disappeared:
                    del self.tracks[tid]
                    del self.disappeared[tid]

        return self.tracks


# ============================================================
# MAIN
# ============================================================
def main():
    if not os.path.exists(MODEL_PATH):
        print(f"[ERROR] Model '{MODEL_PATH}' tidak ditemukan!")
        return

    import torch
    device = "cuda" if (USE_GPU and torch.cuda.is_available()) else "cpu"
    print(f"[INFO] Memuat model YOLOv8 → device={device} ...")
    model = YOLO(MODEL_PATH)
    model.to(device)

    dummy = np.zeros((INFER_SIZE, INFER_SIZE, 3), dtype=np.uint8)
    model(dummy, conf=CONFIDENCE, imgsz=INFER_SIZE, verbose=False)
    print("[INFO] Model warmup selesai.")
    print(f"[INFO] Kelas: {model.names}")

    counts  = load_counts()
    tracker = CentroidTracker(max_dist=TRACKER_MAX_DIST)

    cam_index = cari_kamera_linux() if IS_LINUX else CAMERA_INDEX

    cap, cam_backend = buka_kamera(cam_index)
    if cap is None:
        print("\n[ERROR] Semua percobaan buka kamera GAGAL!")
        if IS_LINUX:
            print("  Solusi di Raspi:")
            print("  1. Cek kamera terpasang: ls /dev/video*")
            print("  2. Lihat detail device: v4l2-ctl --list-devices")
            print("  3. Pastikan user dalam grup video: sudo usermod -aG video $USER")
            print(f"  4. Ganti CAMERA_INDEX manual di detector.py (coba 0, 1, atau 2)")
        else:
            print("  Solusi di Windows:")
            print("  1. Tutup semua aplikasi yang menggunakan kamera (Zoom, Teams, dll)")
            print("  2. Cek Settings Windows → Privacy → Camera → pastikan diizinkan")
            print(f"  3. Ganti CAMERA_INDEX di detector.py (coba 0, 1, atau 2)")
        return

    # Laporkan status kamera ke Flask
    report_camera_status(cam_index, cam_backend, 0.0)

    last_send   = time.time()
    last_date   = datetime.date.today()
    last_month  = datetime.date.today().month
    last_year   = datetime.date.today().year
    frame_num   = 0
    fps_timer   = time.time()
    fps         = 0.0
    fps_count   = 0
    fps_report_timer = time.time()  # untuk laporan FPS berkala ke Flask

    print("=" * 60)
    print("  DRUM COUNTER — CONVEYOR MODE [FAST]")
    print(f"  Server    : {SERVER_URL}")
    print(f"  Kamera    : index={cam_index}, backend={cam_backend}")
    print(f"  Device    : {device.upper()}")
    print(f"  Conf      : {CONFIDENCE}  |  imgsz : {INFER_SIZE}")
    print(f"  Garis     : axis={LINE_AXIS.upper()}, posisi={LINE_RATIO*100:.0f}%")
    print(f"  MinFrames : {MIN_FRAMES}  |  MinGerak : {MIN_MOVEMENT} px")
    print(f"  Mode      : {'HEADLESS (SSH/no-display)' if HEADLESS else 'GUI (dengan jendela kamera)'}")
    if not HEADLESS:
        print("  Tekan Q untuk berhenti")
    print("=" * 60)

    while True:
        ret, frame = cap.read()
        if not ret or frame is None:
            print("[WARN] Gagal baca frame, mencoba lagi...")
            time.sleep(0.05)
            continue

        if np.mean(frame) < 3:
            continue

        frame_num += 1
        h, w = frame.shape[:2]

        line_pos = int(h * LINE_RATIO) if LINE_AXIS == "y" else int(w * LINE_RATIO)

        counts = check_reset_flag(counts)

        today = datetime.date.today()
        if today != last_date:
            print(f"[INFO] Hari baru! Reset harian ({counts['daily']} drum kemarin)")
            counts["daily"]     = 0
            counts["last_date"] = str(today)
            last_date = today
            save_counts(counts)
        if today.month != last_month:
            print("[INFO] Bulan baru! Reset bulanan.")
            counts["monthly"]    = 0
            counts["last_month"] = today.month
            last_month = today.month
            save_counts(counts)
        if today.year != last_year:
            print("[INFO] Tahun baru! Reset tahunan.")
            counts["yearly"]    = 0
            counts["last_year"] = today.year
            last_year = today.year
            save_counts(counts)

        # ── YOLO Inferensi ──
        run_yolo   = (FRAME_SKIP == 0) or (frame_num % (FRAME_SKIP + 1) == 0)
        centroids  = []
        boxes_draw = []

        if run_yolo:
            results = model(frame, conf=CONFIDENCE, imgsz=INFER_SIZE,
                            verbose=False, device=device)[0]
            for box in results.boxes:
                x1, y1, x2, y2 = map(int, box.xyxy[0])
                conf_val = float(box.conf[0])
                class_id = int(box.cls[0])
                label    = model.names[class_id]
                cx = (x1 + x2) // 2
                cy = (y1 + y2) // 2
                centroids.append((cx, cy))
                boxes_draw.append((x1, y1, x2, y2, label, conf_val))

        tracks = tracker.update(centroids)

        for (x1, y1, x2, y2, label, conf_val) in boxes_draw:
            cv2.rectangle(frame, (x1, y1), (x2, y2), (0, 255, 0), 2)
            tag = f"{label} {conf_val:.2f}"
            (tw, th), _ = cv2.getTextSize(tag, cv2.FONT_HERSHEY_SIMPLEX, 0.55, 2)
            cv2.rectangle(frame, (x1, y1 - th - 6), (x1 + tw + 4, y1), (0, 200, 0), -1)
            cv2.putText(frame, tag, (x1 + 2, y1 - 3),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.55, (0, 0, 0), 2)

        zone_size = int(h * 0.10) if LINE_AXIS == "y" else int(w * 0.10)

        for tid, info in tracks.items():
            cx, cy = info["centroid"]
            px, py = info["prev"]
            frames = info["frames"]
            fx, fy = info["first_pos"]

            if LINE_AXIS == "x":
                total_move = abs(cx - fx)
                crossed    = True  # Bypass garis agar langsung dihitung detik itu juga
            else:
                total_move = abs(cy - fy)
                crossed    = True  # Bypass garis agar langsung dihitung detik itu juga

            # Langsung hitung asalkan terdeteksi stabil (minimal 2 frame berturut-turut)
            eligible = (frames >= MIN_FRAMES)

            if eligible and not info["counted"]:
                counts["daily"]   += 1
                counts["monthly"] += 1
                counts["yearly"]   = counts.get("yearly", 0) + 1
                info["counted"]    = True
                send_to_server(counts["daily"], counts["monthly"],
                               counts.get("yearly", 0), immediate=True)
                save_counts(counts)
                print(f"  ✔ Drum #{counts['daily']} tercatat! "
                      f"[gerak:{total_move}px | Bln:{counts['monthly']} | Thn:{counts['yearly']}]")

            id_color = (0, 255, 100) if eligible else (0, 200, 255)
            if info["counted"]:
                id_color = (100, 100, 255)
            cv2.putText(frame, f"ID{tid}", (cx - 20, cy - 10),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.45, id_color, 1)

        # ── Garis Hitung ──
        if LINE_AXIS == "x":
            cv2.line(frame, (line_pos, 0), (line_pos, h), (0, 255, 255), 2)
            cv2.putText(frame, "GARIS HITUNG", (line_pos + 5, 30),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)
        else:
            cv2.line(frame, (0, line_pos), (w, line_pos), (0, 255, 255), 2)
            cv2.putText(frame, "-- GARIS HITUNG --", (10, line_pos - 8),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)

        # ── FPS ──
        fps_count += 1
        elapsed = time.time() - fps_timer
        if elapsed >= 1.0:
            fps = fps_count / elapsed
            fps_count = 0
            fps_timer = time.time()

        # ── Panel Info ──
        overlay = frame.copy()
        cv2.rectangle(overlay, (0, 0), (400, 145), (10, 10, 30), -1)
        frame = cv2.addWeighted(overlay, 0.70, frame, 0.30, 0)
        cv2.rectangle(frame, (0, 0), (400, 145), (0, 180, 255), 2)

        cv2.putText(frame, f"Drum Hari Ini : {counts['daily']}",
                    (12, 40), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 220, 255), 2)
        cv2.putText(frame, f"Drum Bulan Ini: {counts['monthly']}",
                    (12, 82), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 100), 2)
        cv2.putText(frame, f"Drum Tahun   : {counts.get('yearly', 0)}",
                    (12, 118), cv2.FONT_HERSHEY_SIMPLEX, 0.65, (200, 200, 0), 1)

        ts = datetime.datetime.now().strftime("%Y-%m-%d  %H:%M:%S")
        cv2.putText(frame, ts, (w - 305, 22),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.55, (180, 180, 180), 1)
        cv2.putText(frame, f"FPS: {fps:>5.1f}", (w - 130, 50),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 200, 255), 2)
        cv2.putText(frame, f"Deteksi: {len(centroids)} obj",
                    (w - 210, h - 12), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)

        # ── Heartbeat ke Server ──
        if time.time() - last_send >= SEND_INTERVAL:
            send_to_server(counts["daily"], counts["monthly"], counts.get("yearly", 0), immediate=False)
            last_send = time.time()

        # ── Laporkan FPS ke Flask setiap 3 detik ──
        if time.time() - fps_report_timer >= 3.0:
            try:
                import requests as _req
                _req.post(SERVER_URL + "/detector-status",
                          json={"running": True, "index": cam_index,
                                "backend": cam_backend, "fps": round(fps, 1)},
                          timeout=1.0)
            except Exception:
                pass
            fps_report_timer = time.time()

        # ── Simpan frame ke file (SELALU — baik headless maupun GUI) ──
        # Ini adalah mekanisme utama live streaming ke web browser
        save_frame_to_file(frame)

        # ── Kirim frame via HTTP jika HEADLESS (tambahan untuk sinkronisasi cepat) ──
        send_frame_to_server(frame)

        # ── Tampilkan GUI (hanya jika bukan headless) ──
        if not HEADLESS:
            cv2.imshow("Drum Counter — Tekan Q untuk berhenti", frame)
            if cv2.waitKey(1) & 0xFF == ord("q"):
                break

    cap.release()
    if not HEADLESS:
        cv2.destroyAllWindows()
    save_counts(counts)
    print("\n[INFO] Detektor dihentikan.")
    print(f"  Total hari ini : {counts['daily']} drum")
    print(f"  Total bulan ini: {counts['monthly']} drum")
    print(f"  Total tahun ini: {counts.get('yearly', 0)} drum")


if __name__ == "__main__":
    main()
