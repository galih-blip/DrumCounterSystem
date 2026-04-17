"""
DIAGNOSA KAMERA MENDALAM
Cari tahu PERSIS kenapa frame hitam dan konfigurasi yang benar
"""
import cv2
import numpy as np
import time

BACKENDS = [
    ("CAP_DSHOW",  cv2.CAP_DSHOW),
    ("CAP_MSMF",   cv2.CAP_MSMF),
    ("CAP_V4L2",   getattr(cv2, "CAP_V4L2", -1)),
    ("Auto",       None),
]

print("=" * 60)
print("  DIAGNOSA KAMERA MENDALAM")
print("=" * 60)

best = None   # (index, backend_name, backend_id, cap)

for idx in range(4):
    for bname, backend in BACKENDS:
        if backend == -1:
            continue
        try:
            if backend is None:
                cap = cv2.VideoCapture(idx)
            else:
                cap = cv2.VideoCapture(idx, backend)

            if not cap.isOpened():
                print(f"  [{idx}][{bname}] ✘ Tidak bisa dibuka")
                cap.release()
                continue

            # Set MJPG codec — penting untuk beberapa webcam
            cap.set(cv2.CAP_PROP_FOURCC, cv2.VideoWriter_fourcc(*"MJPG"))
            cap.set(cv2.CAP_PROP_FRAME_WIDTH,  640)
            cap.set(cv2.CAP_PROP_FRAME_HEIGHT, 480)
            cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)

            # Tunggu kamera hangat (penting!)
            time.sleep(0.5)

            # Buang banyak frame awal
            black_count = 0
            ok_count    = 0
            for _ in range(30):
                ret, frame = cap.read()
                if not ret or frame is None:
                    continue
                mean = np.mean(frame)
                if mean < 5:
                    black_count += 1
                else:
                    ok_count += 1

            # Baca frame terakhir untuk cek
            ret, frame = cap.read()
            mean_val = np.mean(frame) if (ret and frame is not None) else 0

            status = ""
            if not ret or frame is None:
                status = "✘ Gagal baca frame"
            elif mean_val < 5:
                status = f"⚠ HITAM (mean={mean_val:.2f}, ok={ok_count}/30)"
            else:
                status = f"✔ OK! (mean={mean_val:.2f}, ok={ok_count}/30)"
                if best is None:
                    best = (idx, bname, backend, cap)

            print(f"  [{idx}][{bname}] {status}")

            if best and best[3] is cap:
                pass  # jangan release yang terbaik
            else:
                cap.release()

        except Exception as e:
            print(f"  [{idx}][{bname}] ✘ Error: {e}")

print()
if best is None:
    print("❌ TIDAK ADA kamera yang bisa menghasilkan frame normal!")
    print()
    print("Kemungkinan penyebab layar HITAM:")
    print("  1. Kamera dipakai aplikasi lain → tutup Zoom, Teams, OBS, dll")
    print("  2. Privacy setting Windows memblokir kamera")
    print("     → Buka: Settings > Privacy > Camera → aktifkan")
    print("  3. Driver kamera bermasalah → update driver di Device Manager")
    print("  4. Kamera butuh waktu lebih lama untuk inisialisasi")
    print("     → Coba cabut-pasang kabel USB kamera")
else:
    idx, bname, backend, cap = best
    print(f"✅ Kamera TERBAIK: index={idx}, backend={bname}")
    print(f"   → Buka jendela kamera selama 5 detik...")
    print()

    start = time.time()
    fc = 0
    while time.time() - start < 5:
        ret, frame = cap.read()
        if not ret or frame is None:
            continue
        fc += 1
        elapsed = time.time() - start
        fps = fc / max(elapsed, 0.001)
        cv2.putText(frame, f"OK! idx={idx} backend={bname}",
                    (20, 40), cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 0), 2)
        cv2.putText(frame, f"FPS: {fps:.1f}  Frame: {fc}",
                    (20, 80), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (0, 220, 255), 2)
        cv2.imshow("DIAGNOSA KAMERA — Tekan Q untuk tutup", frame)
        if cv2.waitKey(1) & 0xFF == ord("q"):
            break

    cap.release()
    cv2.destroyAllWindows()
    print(f"✅ Berhasil! Total frame: {fc}")
    print()
    print("=" * 60)
    print(f"  GUNAKAN di detector.py:")
    print(f"    CAMERA_INDEX = {idx}")

    if backend == cv2.CAP_DSHOW:
        print(f"  Backend: CAP_DSHOW → sudah benar (default)")
    elif backend == cv2.CAP_MSMF:
        print(f"  Backend: CAP_MSMF  → ganti di open_camera()")
    print("=" * 60)
