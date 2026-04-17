import cv2
import sys

print("=" * 50)
print("  TES KAMERA LENGKAP")
print("=" * 50)

# Coba semua backend
backends = [
    ("CAP_DSHOW (DirectShow)", cv2.CAP_DSHOW),
    ("CAP_MSMF (Media Foundation)", cv2.CAP_MSMF),
    ("Default (Auto)", 0),
]

found_index = None
found_backend = None

for idx in range(5):
    for backend_name, backend in backends:
        try:
            cap = cv2.VideoCapture(idx, backend) if backend != 0 else cv2.VideoCapture(idx)
            if cap.isOpened():
                ret, frame = cap.read()
                if ret and frame is not None:
                    w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH))
                    h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
                    print(f"  ✔ Index {idx} [{backend_name}] → OK! Resolusi: {w}x{h}")
                    if found_index is None:
                        found_index = idx
                        found_backend = backend_name
                else:
                    print(f"  ✘ Index {idx} [{backend_name}] → Terbuka tapi gagal baca frame")
            else:
                print(f"  ✘ Index {idx} [{backend_name}] → Tidak bisa dibuka")
            cap.release()
        except Exception as e:
            print(f"  ✘ Index {idx} [{backend_name}] → Error: {e}")

print()
if found_index is not None:
    print(f"✅ Kamera ditemukan di: index={found_index}, backend={found_backend}")
    print(f"   → Ubah CAMERA_INDEX = {found_index} di detector.py")

    # Tampilkan jendela kamera langsung sebagai tes
    print()
    print("Membuka jendela kamera selama 5 detik... (tekan Q untuk tutup lebih cepat)")

    # Tentukan backend
    if "CAP_DSHOW" in found_backend:
        cap_test = cv2.VideoCapture(found_index, cv2.CAP_DSHOW)
    elif "CAP_MSMF" in found_backend:
        cap_test = cv2.VideoCapture(found_index, cv2.CAP_MSMF)
    else:
        cap_test = cv2.VideoCapture(found_index)

    import time
    start = time.time()
    frame_count = 0

    while time.time() - start < 5:
        ret, frame = cap_test.read()
        if ret:
            frame_count += 1
            cv2.putText(frame, f"TES KAMERA OK - Frame #{frame_count}", (20, 40),
                        cv2.FONT_HERSHEY_SIMPLEX, 0.9, (0, 255, 0), 2)
            cv2.imshow("Tes Kamera – Tekan Q untuk tutup", frame)
        else:
            print("Gagal baca frame saat tampilan!")
            break

        if cv2.waitKey(1) & 0xFF == ord('q'):
            break

    cap_test.release()
    cv2.destroyAllWindows()
    print(f"✅ Total frame terbaca: {frame_count}")

else:
    print("❌ TIDAK ADA KAMERA YANG BISA DIPAKAI!")
    print()
    print("Kemungkinan penyebab:")
    print("  1. Kamera sedang dipakai aplikasi lain (Zoom, Teams, OBS, dll)")
    print("     → Tutup semua aplikasi yang pakai kamera lalu coba lagi")
    print("  2. Driver kamera belum terinstall")
    print("     → Cek Device Manager, lihat apakah ada tanda seru kuning")
    print("  3. Kabel USB kamera longgar / belum terhubung")
    print("     → Cabut dan pasang lagi kameranya")
    print("  4. Kamera eksternal butuh waktu inisialisasi")
    print("     → Tunggu beberapa detik setelah colok, lalu coba lagi")
