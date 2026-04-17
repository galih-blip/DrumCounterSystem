import cv2
import requests
import json
import os
import datetime
import time
import threading
import queue
import numpy as np
from ultralytics import YOLO

# ============================================================
# KONFIGURASI — Sesuaikan seperlunya
# ============================================================
MODEL_PATH       = "best.pt"
SERVER_URL       = "http://localhost:5000"
CAMERA_INDEX     = 1           # ← Dipakai di Windows. Di Linux/Raspi: auto-deteksi
CONFIDENCE       = 0.40
SEND_INTERVAL    = 0.3   # Heartbeat interval (detik) — untuk sinkronisasi rutin
RESET_FLAG_FILE  = "reset.flag"

# ── Garis Hitung ──────────────────────────────────────────
# LINE_AXIS = "y"  → garis HORIZONTAL (conveyor kiri-kanan)
# LINE_AXIS = "x"  → garis VERTIKAL   (conveyor atas-bawah)
LINE_AXIS  = "y"
LINE_RATIO = 0.5   # 0.5 = tengah layar

# ── Tracker (optimalkan untuk conveyor cepat) ─────────────
TRACKER_MAX_DIST = 90    # Jarak max px antar frame (disesuaikan resolusi 640x480)
MIN_FRAMES       = 1     # Minimal 1 frame terdeteksi langsung dihitung
MIN_MOVEMENT     = 3     # Minimal 3px gerakan (diperlonggar dari 5px)

# ── Performa YOLO ──────────────────────────────────────────
INFER_SIZE   = 320    # 320=TERCEPAT, 416=seimbang, 640=terbaik akurasi
FRAME_SKIP   = 0      # JANGAN diubah ke 1 — bisa melewatkan momen crossing!
USE_GPU      = True   # Pakai CUDA GPU jika tersedia (otomatis fallback ke CPU)
# ============================================================

# Mode HEADLESS: aktif saat dijalankan via SSH tanpa display / dari app.py
# Diset otomatis oleh app.py, atau set manual: DETECTOR_HEADLESS=1 python detector.py
HEADLESS = os.environ.get("DETECTOR_HEADLESS", "0") == "1"

COUNTS_FILE = "drum_counts.json"


# ============================================================
# BUKA KAMERA — Paksa DSHOW + MJPG (terbukti dari diagnosa)
# ============================================================
def buka_kamera(index):
    """
    Buka kamera dengan CAP_DSHOW (diutamakan di Windows).
    Jika gagal, fallback ke backend lain.
    Flush 30 frame awal agar tidak hitam.
    """
    # Deteksi OS untuk memilih backend kamera yang tepat
    import platform
    is_linux = platform.system() == "Linux"

    if is_linux:
        # Raspi / Linux: gunakan V4L2
        backends = [
            ("CAP_V4L2", cv2.CAP_V4L2),
            ("Auto",     None),
        ]
    else:
        # Windows: gunakan DSHOW / MSMF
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

            # Paksa codec MJPEG (cegah frame hitam di banyak webcam)
            cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
            cap.set(cv2.CAP_PROP_FRAME_WIDTH,  640)   # Turun dari 1280 → lebih cepat
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)   # Turun dari 720  → lebih cepat
            cap.set(cv2.CAP_PROP_BUFFERSIZE,   1)
            cap.set(cv2.CAP_PROP_FPS,          30)    # Target 30 FPS

            # Tunggu kamera hangat
            time.sleep(1.0)

            # Flush 40 frame agar buffer bersih (cegah hitam)
            ok_count = 0
            for _ in range(40):
                ret, frame = cap.read()
                if ret and frame is not None and np.mean(frame) > 5:
                    ok_count += 1

            # Baca satu frame final untuk verifikasi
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
    Scan /dev/video0 s.d. /dev/video4 untuk menemukan
    device yang betul-betul bisa baca frame (bukan metadata/control device).
    Return index pertama yang berhasil.
    """
    import platform
    if platform.system() != "Linux":
        return CAMERA_INDEX  # Windows: pakai config default

    print("[CAM] Linux terdeteksi — auto-scan kamera di /dev/video0..4 ...")
    for idx in range(5):  # Coba video0, video1, video2, video3, video4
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
                print(f"[CAM] /dev/video{idx} terbuka tapi tidak bisa baca frame (bukan kamera)")
        except Exception as e:
            print(f"[CAM] /dev/video{idx} error: {e}")

    print("[CAM] WARN: Tidak ada kamera yang ditemukan via auto-scan, fallback ke index 0")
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
            counts["yearly"]  = 0   # FIX: reset tahunan juga saat tombol reset web ditekan
            save_counts(counts)
            print("[INFO] ✔ Reset dari web — daily, monthly & yearly direset ke 0")
        except Exception as e:
            print(f"[WARN] Gagal proses reset flag: {e}")
    return counts

# Thread pengiriman ke server (non-blocking)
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

def send_to_server(daily, monthly, yearly, immediate=False):
    """Kirim data ke server. immediate=True = prioritas tinggi (drum baru dihitung)."""
    try:
        # Jika immediate, kosongkan antrian lama agar data terbaru langsung masuk
        if immediate:
            while not _send_queue.empty():
                try: _send_queue.get_nowait()
                except: break
        _send_queue.put_nowait((daily, monthly, yearly, immediate))
    except queue.Full:
        pass


# ============================================================
# CENTROID TRACKER
# ============================================================
class CentroidTracker:
    def __init__(self, max_dist=180):
        self.tracks   = {}
        self.next_id  = 0
        self.max_dist = max_dist

    def update(self, detections):
        new_tracks = {}
        used_ids   = set()

        for (cx, cy) in detections:
            best_id   = None
            best_dist = self.max_dist

            for tid, info in self.tracks.items():
                if tid in used_ids:
                    continue
                tx, ty = info["centroid"]
                dist = np.hypot(cx - tx, cy - ty)
                if dist < best_dist:
                    best_dist = dist
                    best_id   = tid

            if best_id is not None:
                old = self.tracks[best_id]
                new_tracks[best_id] = {
                    "centroid" : (cx, cy),
                    "prev"     : old["centroid"],
                    "first_pos": old["first_pos"],
                    "frames"   : old["frames"] + 1,
                    "counted"  : old["counted"]
                }
                used_ids.add(best_id)
            else:
                new_tracks[self.next_id] = {
                    "centroid" : (cx, cy),
                    "prev"     : (cx, cy),
                    "first_pos": (cx, cy),
                    "frames"   : 1,
                    "counted"  : False
                }
                self.next_id += 1

        self.tracks = new_tracks
        return self.tracks


# ============================================================
# MAIN
# ============================================================
def main():
    if not os.path.exists(MODEL_PATH):
        print(f"[ERROR] Model '{MODEL_PATH}' tidak ditemukan!")
        return

    # Device
    import torch
    device = "cuda" if (USE_GPU and torch.cuda.is_available()) else "cpu"
    print(f"[INFO] Memuat model YOLOv8 → device={device} ...")
    model = YOLO(MODEL_PATH)
    model.to(device)

    # Warmup agar inferensi pertama tidak lambat
    dummy = np.zeros((INFER_SIZE, INFER_SIZE, 3), dtype=np.uint8)
    model(dummy, conf=CONFIDENCE, imgsz=INFER_SIZE, verbose=False)
    print("[INFO] Model warmup selesai.")
    print(f"[INFO] Kelas: {model.names}")

    counts  = load_counts()
    tracker = CentroidTracker(max_dist=TRACKER_MAX_DIST)

    # Auto-deteksi kamera (di Linux/Raspi scan otomatis, di Windows pakai CAMERA_INDEX)
    import platform
    cam_index = cari_kamera_linux() if platform.system() == "Linux" else CAMERA_INDEX

    # Buka kamera
    cap, cam_backend = buka_kamera(cam_index)
    if cap is None:
        print("\n[ERROR] Semua percobaan buka kamera GAGAL!")
        if platform.system() == "Linux":
            print("  Solusi di Raspi:")
            print("  1. Cek kamera terpasang: ls /dev/video*")
            print("  2. Lihat detail device: v4l2-ctl --list-devices")
            print("  3. Pastikan user dalam grup video: sudo usermod -aG video $USER")
            print("  4. Ganti CAMERA_INDEX manual di detector.py (coba 0, 1, atau 2)")
        else:
            print("  Solusi di Windows:")
            print("  1. Tutup semua aplikasi yang menggunakan kamera (Zoom, Teams, dll)")
            print("  2. Cek Settings Windows → Privacy → Camera → pastikan diizinkan")
            print(f"  3. Ganti CAMERA_INDEX di detector.py (coba 0, 1, atau 2)")
        return

    last_send  = time.time()
    last_date  = datetime.date.today()
    last_month = datetime.date.today().month
    last_year  = datetime.date.today().year
    frame_num  = 0
    fps_timer  = time.time()
    fps        = 0.0
    fps_count  = 0

    print("=" * 60)
    print("  DRUM COUNTER — CONVEYOR MODE [FAST]")
    print(f"  Server    : {SERVER_URL}")
    print(f"  Kamera    : index={CAMERA_INDEX}, backend={cam_backend}")
    print(f"  Device    : {device.upper()}")
    print(f"  Conf      : {CONFIDENCE}  |  imgsz : {INFER_SIZE}")
    print(f"  Garis     : axis={LINE_AXIS.upper()}, posisi={LINE_RATIO*100:.0f}%")
    print(f"  MinFrames : {MIN_FRAMES}  |  MinGerak : {MIN_MOVEMENT} px")
    print(f"  Mode      : {'HEADLESS (SSH/no-display)' if HEADLESS else 'GUI (dengan jendela kamera)'}")
    if not HEADLESS:
        print("  Tekan Q untuk berhenti")
    print("=" * 60)

    while True:
        # ── Baca frame (langsung, tanpa threading agar tidak hitam) ──
        ret, frame = cap.read()
        if not ret or frame is None:
            print("[WARN] Gagal baca frame, mencoba lagi...")
            time.sleep(0.05)
            continue

        # Lewati frame jika masih hitam (pemanasan awal)
        if np.mean(frame) < 3:
            continue

        frame_num += 1
        h, w = frame.shape[:2]

        # Posisi garis hitung
        line_pos = int(h * LINE_RATIO) if LINE_AXIS == "y" else int(w * LINE_RATIO)

        # ── Cek reset flag dari web ──
        counts = check_reset_flag(counts)

        # ── Auto-reset harian / bulanan / tahunan ──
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
        run_yolo = (FRAME_SKIP == 0) or (frame_num % (FRAME_SKIP + 1) == 0)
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

        # ── Update Tracker ──
        tracks = tracker.update(centroids)

        # ── Gambar Bounding Box ──
        for (x1, y1, x2, y2, label, conf_val) in boxes_draw:
            cv2.rectangle(frame, (x1, y1), (x2, y2), (0, 255, 0), 2)
            tag = f"{label} {conf_val:.2f}"
            (tw, th), _ = cv2.getTextSize(tag, cv2.FONT_HERSHEY_SIMPLEX, 0.55, 2)
            cv2.rectangle(frame, (x1, y1 - th - 6), (x1 + tw + 4, y1), (0, 200, 0), -1)
            cv2.putText(frame, tag, (x1 + 2, y1 - 3),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.55, (0, 0, 0), 2)

        # ── Logika Hitung Crossing ──
        # Sistem zona: drum dihitung saat masuk zona tengah (±10% garis)
        # Lebih andal — tidak melewatkan saat FPS rendah atau drum cepat
        zone_size = int(h * 0.10) if LINE_AXIS == "y" else int(w * 0.10)

        for tid, info in tracks.items():
            cx, cy  = info["centroid"]
            px, py  = info["prev"]
            frames  = info["frames"]
            fx, fy  = info["first_pos"]

            if LINE_AXIS == "x":
                total_move = abs(cx - fx)
                in_zone    = abs(cx - line_pos) <= zone_size
                was_out    = abs(px - line_pos) > zone_size
                crossed    = (in_zone and was_out) or \
                             (px < line_pos <= cx) or (px > line_pos >= cx)
            else:
                total_move = abs(cy - fy)
                in_zone    = abs(cy - line_pos) <= zone_size
                was_out    = abs(py - line_pos) > zone_size
                crossed    = (in_zone and was_out) or \
                             (py < line_pos <= cy) or (py > line_pos >= cy)

            eligible = (frames >= MIN_FRAMES) and (total_move >= MIN_MOVEMENT)

            if eligible and crossed and not info["counted"]:
                counts["daily"]   += 1
                counts["monthly"] += 1
                counts["yearly"]   = counts.get("yearly", 0) + 1
                info["counted"]    = True
                save_counts(counts)
                print(f"  ✔ Drum #{counts['daily']} tercatat! "
                      f"[gerak:{total_move}px | Bln:{counts['monthly']} | Thn:{counts['yearly']}]")
                # ── KIRIM LANGSUNG ke server tanpa tunggu timer ──
                send_to_server(counts["daily"], counts["monthly"],
                               counts.get("yearly", 0), immediate=True)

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

        # ── Panel Info (semi-transparan) ──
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

        # ── Kirim Heartbeat ke Server (sinkronisasi rutin) ──
        if time.time() - last_send >= SEND_INTERVAL:
            send_to_server(counts["daily"], counts["monthly"], counts.get("yearly", 0), immediate=False)
            last_send = time.time()

        # ── Tampilkan / Mode Headless ──
        if HEADLESS:
            # Headless (SSH/Raspi tanpa monitor): tidak ada GUI, langsung lanjut
            pass
        else:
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
