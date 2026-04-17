const BASE_URL = "";  // Gunakan URL relatif agar bisa diakses dari SSH tunnel manapun

/* ===== ELEMENTS ===== */
const loginPage = document.getElementById("loginPage");
const signupPage = document.getElementById("signupPage");
const monitoringPage = document.getElementById("monitoringPage");

const loginNIP = document.getElementById("loginNIP");
const loginPassword = document.getElementById("loginPassword");
const loginError = document.getElementById("loginError");

const nama = document.getElementById("nama");
const nip = document.getElementById("nip");
const email = document.getElementById("email");
const hp = document.getElementById("hp");
const jabatan = document.getElementById("jabatan");
const signupPassword = document.getElementById("signupPassword");
const signupError = document.getElementById("signupError");

/* ===== AUTH SYSTEM ===== */
function showSignup() {
  loginPage.classList.add("hidden");
  signupPage.classList.remove("hidden");
}

function showLogin() {
  signupPage.classList.add("hidden");
  loginPage.classList.remove("hidden");
}

function signup() {
  if (!nama.value || !nip.value || !email.value || !hp.value || !jabatan.value || !signupPassword.value) {
    signupError.innerText = "Mohon diisi dengan lengkap";
    return;
  }
  if (!email.value.includes("@")) {
    signupError.innerText = "Format email tidak valid";
    return;
  }
  if (signupPassword.value.length !== 8) {
    signupError.innerText = "Password harus tepat 8 karakter";
    return;
  }

  fetch(BASE_URL + "/signup", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      nama: nama.value,
      nip: nip.value,
      email: email.value,
      hp: hp.value,
      jabatan: jabatan.value,
      password: signupPassword.value
    })
  })
    .then(res => res.json())
    .then(data => {
      if (data.success) {
        showToast("✅ " + data.message, "success");
        showLogin();
      } else {
        signupError.innerText = data.message;
      }
    })
    .catch(() => { signupError.innerText = "❌ Server tidak terhubung"; });
}

function login() {
  if (!loginNIP.value || !loginPassword.value) {
    loginError.innerText = "Masukkan NIP dan Password terlebih dahulu";
    return;
  }

  const btn = document.getElementById("btnLogin");
  if (btn) { btn.innerText = "⟳ Memproses..."; btn.disabled = true; }

  fetch(BASE_URL + "/users")
    .then(res => res.json())
    .then(usersList => {
      if (usersList.length === 0) {
        loginError.innerText = "Belum ada akun terdaftar. Silahkan mendaftar terlebih dahulu.";
        if (btn) { btn.innerText = "🔐 MASUK"; btn.disabled = false; }
        return;
      }

      fetch(BASE_URL + "/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          nip: loginNIP.value,
          password: loginPassword.value
        })
      })
        .then(res => res.json())
        .then(data => {
          if (btn) { btn.innerText = "🔐 MASUK"; btn.disabled = false; }
          if (data.success) {
            loginPage.classList.add("hidden");
            monitoringPage.classList.remove("hidden");
            loginError.innerText = "";
            startMonitoring();
          } else {
            loginError.innerText = data.message;
          }
        })
        .catch(() => {
          if (btn) { btn.innerText = "🔐 MASUK"; btn.disabled = false; }
          loginError.innerText = "❌ Server tidak terhubung";
        });
    })
    .catch(() => {
      if (btn) { btn.innerText = "🔐 MASUK"; btn.disabled = false; }
      loginError.innerText = "❌ Server tidak terhubung";
    });
}

/* ===== CHART & REKAP STATE ===== */
let chart = null;
let lastDailyVal = -1;
let lastMonthlyVal = -1;
let lastYearlyVal = -1;
// rekap lokal: diisi dari histori server
let rekapData = {};    // { "tanggal": count }

// Simpan ID interval agar bisa di-pause saat reset
let drumCountInterval = null;

// Label bulan Januari–Desember (fixed)
const MONTH_LABELS = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"];

/* ===== INIT ===== */
window.onload = function () {
  // Inisialisasi chart saat halaman load
  const ctx = document.getElementById("monthlyChart");
  if (ctx && typeof Chart !== "undefined") {
    chart = new Chart(ctx, {
      type: "line",
      data: {
        labels: MONTH_LABELS,
        datasets: [{
          label: "Total Drum",
          data: Array(12).fill(0),
          backgroundColor: "rgba(56,189,248,0.10)",
          borderColor: "#38bdf8",
          borderWidth: 2.5,
          pointBackgroundColor: "#38bdf8",
          pointBorderColor: "#0ea5e9",
          pointRadius: 5,
          pointHoverRadius: 7,
          fill: true,
          tension: 0.4,
        }]
      },
      options: {
        responsive: true,
        plugins: {
          legend: { labels: { color: "#94a3b8", font: { family: "Inter" } } },
          tooltip: {
            callbacks: {
              label: ctx => `${ctx.parsed.y} drum`
            }
          }
        },
        scales: {
          x: {
            ticks: { color: "#64748b", font: { size: 11 } },
            grid: { color: "rgba(30,41,59,0.5)" }
          },
          y: {
            ticks: { color: "#64748b", font: { size: 11 } },
            grid: { color: "rgba(30,41,59,0.5)" },
            beginAtZero: true
          }
        }
      }
    });
  }
  updateTime();
};

/* ===== START MONITORING (dipanggil setelah login) ===== */
function startMonitoring() {
  fetchDrumCount();              // ambil data awal segera
  fetchDrumHistory();            // load histori untuk chart & tabel
  fetchServerStatus();           // tampilkan status server langsung
  updateSystemStatus();          // update tanggal & waktu

  startSSE();                    // SSE: push realtime (instant, menggantikan polling 300ms)
  setInterval(fetchServerStatus, 5000);   // polling status server tiap 5 detik
  setInterval(updateSystemStatus, 3000);  // update clock & tanggal tiap 3 detik
}

/* ===== SSE — SERVER-SENT EVENTS (PUSH REALTIME) ===== */
let eventSource = null;
let _sseRetryTimer = null;

function startSSE() {
  // Tutup koneksi lama jika ada
  if (eventSource) { eventSource.close(); eventSource = null; }
  if (_sseRetryTimer) { clearTimeout(_sseRetryTimer); _sseRetryTimer = null; }
  // Hentikan polling fallback jika SSE aktif
  if (drumCountInterval) { clearInterval(drumCountInterval); drumCountInterval = null; }

  eventSource = new EventSource(BASE_URL + "/stream");

  eventSource.onmessage = function (e) {
    try {
      processCountData(JSON.parse(e.data));
    } catch (err) { /* abaikan parse error */ }
  };

  eventSource.onopen = function () {
    // SSE terhubung — hentikan polling fallback jika masih aktif
    if (drumCountInterval) { clearInterval(drumCountInterval); drumCountInterval = null; }
  };

  eventSource.onerror = function () {
    // SSE putus — aktifkan polling 300ms sebagai fallback
    if (eventSource) { eventSource.close(); eventSource = null; }
    if (!drumCountInterval) {
      drumCountInterval = setInterval(fetchDrumCount, 300);
    }
    // Coba sambung ulang SSE setelah 3 detik
    _sseRetryTimer = setTimeout(() => {
      if (!eventSource) startSSE();
    }, 3000);
  };
}

/* ===== PROSES DATA COUNTER (dipakai SSE & polling) ===== */
function processCountData(data) {
  const daily = data.daily || 0;
  const monthly = data.monthly || 0;
  const yearly = data.yearly || 0;

  // Flash animasi jika angka bertambah
  if (daily > lastDailyVal && lastDailyVal >= 0) flashCounter("dailyCounter");
  if (monthly > lastMonthlyVal && lastMonthlyVal >= 0) flashCounter("monthlyCounter");
  if (yearly > lastYearlyVal && lastYearlyVal >= 0) flashCounter("yearlyCounter");

  setEl("dailyCounter", daily);
  setEl("monthlyCounter", monthly);
  setEl("yearlyCounter", yearly);

  // Update rekap & chart hanya jika ada perubahan
  if (daily !== lastDailyVal || monthly !== lastMonthlyVal || yearly !== lastYearlyVal) {
    lastDailyVal = daily;
    lastMonthlyVal = monthly;
    lastYearlyVal = yearly;

    const todayKey = getTodayKey();
    rekapData[todayKey] = daily;
    updateRekapTable();
    updateChart();
  }
}

/* ===== FETCH DRUM COUNT (polling fallback jika SSE putus) ===== */
function fetchDrumCount() {
  fetch(BASE_URL + "/drum-data")
    .then(res => res.json())
    .then(data => processCountData(data))
    .catch(() => { /* silent fail – kamera mungkin belum aktif */ });
}

/* ===== FLASH ANIMASI COUNTER ===== */
function flashCounter(id) {
  const el = document.getElementById(id);
  if (!el) return;
  el.classList.remove("counter-flash");
  // Force reflow agar animasi ulang
  void el.offsetWidth;
  el.classList.add("counter-flash");
  setTimeout(() => el.classList.remove("counter-flash"), 600);
}

/* ===== FETCH HISTORI (dari server JSON) ===== */
function fetchDrumHistory() {
  fetch(BASE_URL + "/drum-history")
    .then(res => res.json())
    .then(history => {
      // Isi rekap harian dari histori server
      const daily = history.daily || {};
      rekapData = {};

      // Tampilkan 30 hari terakhir
      const keys = Object.keys(daily).sort().slice(-30);
      keys.forEach(k => {
        rekapData[k] = daily[k];
      });

      updateRekapTable();
      buildChartFromHistory(history.monthly || {});
    })
    .catch(() => { /* server mungkin baru start, tidak ada histori */ });
}

/* ===== UPDATE REKAP TABLE ===== */
function updateRekapTable() {
  const tbody = document.getElementById("rekapTable");
  if (!tbody) return;

  const keys = Object.keys(rekapData).sort().reverse(); // terbaru di atas
  if (keys.length === 0) {
    tbody.innerHTML = `<tr><td colspan="2" style="text-align:center;color:var(--text-muted);padding:24px">Belum ada rekap</td></tr>`;
    return;
  }

  tbody.innerHTML = keys.map(tgl => `
    <tr>
      <td>${formatDate(tgl)}</td>
      <td style="font-family:var(--font-mono);font-weight:600;color:var(--primary)">${rekapData[tgl]}</td>
    </tr>
  `).join("");
}

/* ===== BUILD CHART FROM MONTHLY HISTORY ===== */
function buildChartFromHistory(monthly) {
  if (!chart) return;

  // Ambil tahun saat ini untuk filter data Jan–Des tahun ini
  const currentYear = new Date().getFullYear();
  const values = Array(12).fill(0);

  Object.keys(monthly).forEach(k => {
    const [y, m] = k.split("-");
    if (parseInt(y) === currentYear) {
      const monthIdx = parseInt(m) - 1; // 0-indexed
      if (monthIdx >= 0 && monthIdx < 12) {
        values[monthIdx] = monthly[k];
      }
    }
  });

  // BUGFIX: lastMonthlyVal bisa -1 saat pertama load (sebelum fetchDrumCount selesai).
  // Gunakan nilai dari history jika lastMonthlyVal belum ada, atau pakai yang lebih baru.
  const thisMonthIdx = new Date().getMonth();
  if (lastMonthlyVal > 0) {
    // Ambil nilai terbesar antara history dan nilai realtime
    values[thisMonthIdx] = Math.max(values[thisMonthIdx], lastMonthlyVal);
  }
  // Jika lastMonthlyVal masih -1 (belum ada data realtime), biarkan nilai dari history

  chart.data.labels = MONTH_LABELS;
  chart.data.datasets[0].data = values;
  chart.update();
}

/* ===== UPDATE CHART REALTIME ===== */
function updateChart() {
  if (!chart) return;
  // BUGFIX: pastikan data array sudah ada sebelum diupdate
  if (!chart.data.datasets[0].data || chart.data.datasets[0].data.length !== 12) {
    chart.data.datasets[0].data = Array(12).fill(0);
  }
  // Update nilai bulan ini di chart (index bulan saat ini)
  const monthIdx = new Date().getMonth(); // 0=Jan, 11=Des
  const val = lastMonthlyVal >= 0 ? lastMonthlyVal : 0;
  chart.data.datasets[0].data[monthIdx] = val;
  chart.update("none"); // update tanpa animasi ulang agar smooth
}

/* ===== FETCH SERVER STATUS ===== */
function fetchServerStatus() {
  fetch(BASE_URL + "/server-status")
    .then(res => res.json())
    .then(data => {
      updateStatusUI(data.online, data.status);
    })
    .catch(() => {
      // Fallback: cek jam lokal
      const h = new Date().getHours();
      const m = new Date().getMinutes();
      const t = h * 100 + m;
      updateStatusUI(t >= 800 && t <= 1500, t >= 800 && t <= 1500 ? "ONLINE" : "OFFLINE");
    });
}

function updateStatusUI(online, text) {
  const badge = document.getElementById("serverBadge");
  const badgeText = document.getElementById("serverBadgeText");
  const statusEl = document.getElementById("status");
  const noteEl = document.getElementById("statusNote");

  if (badge) {
    badge.className = `server-badge ${online ? "online" : "offline"}`;
    if (badgeText) badgeText.innerText = text;
  }
  if (statusEl) {
    statusEl.className = `status-text ${online ? "online" : "offline"}`;
    statusEl.innerText = text;
  }
  if (noteEl) {
    noteEl.innerText = online ? "✅ Dalam jam operasional" : "⚠️ Di luar jam kerja (08.00–15.00)";
  }
}

/* ===== UPDATE SYSTEM (clock, date) ===== */
function updateSystemStatus() {
  const now = new Date();
  const dateEl = document.getElementById("datetime");
  if (dateEl) {
    dateEl.innerText = now.toLocaleDateString("id-ID", {
      weekday: "long", day: "numeric", month: "long", year: "numeric"
    });
  }
}

/* ===== CLOCK ===== */
function updateTime() {
  const now = new Date();
  const jam = String(now.getHours()).padStart(2, "0");
  const menit = String(now.getMinutes()).padStart(2, "0");
  const detik = String(now.getSeconds()).padStart(2, "0");
  setEl("currentTime", `${jam}:${menit}:${detik}`);
}
setInterval(updateTime, 1000);

/* ===== RESET COUNT ===== */
function konfirmasiReset() {
  const confirmMsg =
    "⚠️ KONFIRMASI RESET\n\n" +
    "Tombol Reset akan mereset:\n" +
    "• Jumlah drum hari ini → 0\n" +
    "• Total drum bulan ini → 0\n" +
    "• Total drum tahun ini → 0\n\n" +
    "Catatan:\n" +
    "• Histori rekap tetap tersimpan\n" +
    "• Reset tahunan otomatis juga terjadi 1 Januari\n\n" +
    "Lanjutkan reset?";

  if (!confirm(confirmMsg)) return;
  doReset();
}

function doReset() {
  const btn = document.getElementById("btnReset");
  if (btn) { btn.disabled = true; btn.innerText = "⟳ Mereset..."; }

  // ====== LANGKAH 1: PAUSE SSE & polling agar tidak menimpa nilai 0 ======
  if (eventSource) { eventSource.close(); eventSource = null; }
  if (_sseRetryTimer) { clearTimeout(_sseRetryTimer); _sseRetryTimer = null; }
  if (drumCountInterval) { clearInterval(drumCountInterval); drumCountInterval = null; }

  // ====== LANGKAH 2: OPTIMISTIC UPDATE – tampilkan 0 LANGSUNG ======
  lastDailyVal = 0;
  lastMonthlyVal = 0;
  lastYearlyVal = 0;
  setEl("dailyCounter", 0);
  setEl("monthlyCounter", 0);
  setEl("yearlyCounter", 0);

  // ====== LANGKAH 3: Bersihkan SEMUA rekap data, tampilkan hari ini = 0 ======
  rekapData = {};
  rekapData[getTodayKey()] = 0;
  updateRekapTable();

  // ====== LANGKAH 4: Reset grafik ke semua 0 ======
  if (chart) {
    chart.data.datasets[0].data = Array(12).fill(0);
    chart.update();
  }

  // ====== LANGKAH 5: Kirim request reset ke server ======
  fetch(BASE_URL + "/reset-count", { method: "POST" })
    .then(res => res.json())
    .then(data => {
      if (data.success) {
        showToast("✅ Semua hitungan berhasil direset ke 0", "success");
      } else {
        showToast("❌ Gagal mereset hitungan", "error");
      }
    })
    .catch(() => { showToast("❌ Server tidak terhubung", "error"); })
    .finally(() => {
      if (btn) { btn.disabled = false; btn.innerText = "🔄 Reset Hitungan"; }
      // ====== LANGKAH 6: Resume SSE setelah reset selesai ======
      startSSE();
    });
}

/* ===== BACK TO LOGIN ===== */
function backToLogin() {
  monitoringPage.classList.add("hidden");
  loginPage.classList.remove("hidden");
}

/* ===== HELPERS ===== */
function setEl(id, val) {
  const el = document.getElementById(id);
  if (el) el.innerText = val;
}

function getTodayKey() {
  const now = new Date();
  const y = now.getFullYear();
  const m = String(now.getMonth() + 1).padStart(2, "0");
  const d = String(now.getDate()).padStart(2, "0");
  return `${y}-${m}-${d}`;
}

function getThisMonthKey() {
  const now = new Date();
  const y = now.getFullYear();
  const m = String(now.getMonth() + 1).padStart(2, "0");
  return `${y}-${m}`;
}
// Catatan: getThisMonthKey() disiapkan untuk kebutuhan filter di masa depan

function formatDate(isoDate) {
  // "2026-04-02" → "Kamis, 2 April 2026"
  try {
    const d = new Date(isoDate + "T00:00:00");
    return d.toLocaleDateString("id-ID", { weekday: "short", day: "numeric", month: "short", year: "numeric" });
  } catch { return isoDate; }
}

/* ===== TOAST ===== */
function showToast(msg, type = "success") {
  const container = document.getElementById("toastContainer");
  if (!container) return;
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.innerText = msg;
  container.appendChild(el);
  setTimeout(() => el.remove(), 3500);
}

/* ===== STATUS INIT on load =====
 * BUGFIX: fetchServerStatus() hanya boleh dipanggil setelah login,
 * via startMonitoring(). Pemanggilan global dihapus untuk mencegah
 * request API yang tidak perlu saat berada di halaman login.
 * startMonitoring() sudah memanggil fetchServerStatus() dan setInterval-nya.
 */