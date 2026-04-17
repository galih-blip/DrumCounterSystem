import cv2

print("Scanning kamera yang tersedia...")
found = []

for i in range(5):
    cap = cv2.VideoCapture(i, cv2.CAP_DSHOW)
    if cap.isOpened():
        ret, frame = cap.read()
        if ret:
            status = "OK - bisa baca frame"
            found.append(i)
        else:
            status = "TERBUKA tapi gagal baca frame"
        print(f"  Index {i}: {status}")
    else:
        print(f"  Index {i}: Tidak tersedia")
    cap.release()

print()
if found:
    print(f"Kamera yang bisa dipakai: index {found}")
    print(f"Gunakan CAMERA_INDEX = {found[0]} di detector.py")
else:
    print("Tidak ada kamera yang ditemukan!")
    print("Kemungkinan penyebab:")
    print("  1. Kamera sedang dipakai aplikasi lain (tutup Zoom, Teams, dll)")
    print("  2. Driver kamera belum terpasang")
    print("  3. Kamera tidak terhubung")
