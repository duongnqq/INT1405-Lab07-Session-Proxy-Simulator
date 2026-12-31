# INT1405 — Hệ thống Phân tán | Lecture 07: Client-Centric Session Proxy Simulator

## (A) Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | INT1405 Hệ thống Phân tán |
| **Họ và tên sinh viên** | Nguyễn Quốc Dương |
| **Mã sinh viên** | `N23DCCN150` |
| **Email trường cung cấp** | `n23dccn150@student.ptithcm.edu.vn` |
| **Tài khoản GitHub** | `duongnqq` (repository ở chế độ **Public** để giảng viên `lehathanh@ptithcm.edu.vn` truy cập chấm bài) |

---

## (B) Thông tin mô tả bài tập

### 1. Chương và đề bài như đã giao

* **Chương:** Lecture 07 — *Consistency Models* (Slides 27–32, 37–38)
* **Tên bài tập:** Client-Centric Session Proxy Simulator
* **Ngôn ngữ cho phép:** Python, Java, or Go (**chọn Python 3.11+**, chỉ dùng thư viện chuẩn — không cần cài đặt package ngoài)
* **Mô tả tổng quan:** Client proxy between client apps and 3 replicated stores (`S1`, `S2`, `S3`) tracking session vectors (`V_read`, `V_write`).
* **Sản phẩm phải nộp (Deliverables):** Proxy & replica simulator code, stale-replica recovery trace, design report.
* **Yêu cầu chức năng (Slide 37):**
  1. Proxy tracks client session vectors `V_read`, `V_write`.
  2. Implement Monotonic Reads and Read-Your-Writes enforcement logic.
  3. Simulate network delay/divergence across replicas `S1`, `S2`, `S3`.
  4. Verify proxy stalls/fetches write sets when client routes to stale replica.
* **Tiêu chí chấm điểm (100,0% = 10 điểm):**
  * **Session Vector Tracking & Validation Logic (40%):** Correct tracking and comparison of client `V_read` and `V_write` vectors.
  * **Monotonic Reads & Read-Your-Writes Enforcement (30%):** Proxy enforces both session guarantees across replica switches.
  * **Stale Replica Write-Set Fetching & Recovery (20%):** Proxy stalls and fetches missing write sets when routed to stale replica.
  * **Code Documentation & Design Report (10%):** Clean code comments and clear explanation of session guarantee behavior.

---

### 2. Cấu trúc thư mục

```text
.
├── main.py              # Mã nguồn mô phỏng hoàn chỉnh (VectorClock, Replica, SimulatedNetwork, SessionProxy, 4 scenarios & 10 self-tests)
├── DESIGN_REPORT.md     # Báo cáo thiết kế chi tiết và đối chiếu rubric
├── README.md            # Thông tin bài nộp và hướng dẫn chạy
├── logs/
│   └── sample_trace.txt # Kết quả console execution trace thực tế
├── screenshots/         # Thư mục lưu ảnh chụp màn hình terminal minh chứng
└── .gitignore
```

> Lưu ý: Đề bài không yêu cầu web dashboard, nên bài nộp giữ tối giản ở mức console/terminal log và chỉ dùng **1 lệnh duy nhất** để chạy.

---

### 3. Hướng dẫn cài đặt và chạy chương trình

#### Bước 1: Yêu cầu môi trường
* **Python 3.11 trở lên** (đã chạy kiểm chứng trên Python 3.14.0).
* **Không cần `pip install` bất kỳ thư viện ngoài nào** (100% Python Standard Library).

#### Bước 2: Clone repository
```bash
git clone https://github.com/duongnqq/INT1405-Lab07-Session-Proxy-Simulator.git
cd INT1405-Lab07-Session-Proxy-Simulator
```

#### Bước 3: Thực thi chương trình (1 lệnh duy nhất)
```bash
# Chạy toàn bộ 4 kịch bản (RYW Slide 38, Monotonic Reads Slide 27, Baseline Anomaly, Stall & Recovery)
python main.py
```

Hoặc chạy riêng từng kịch bản / bộ kiểm thử tích hợp:
```bash
python main.py --scenario ryw       # Đúng execution trace mẫu Slide 38
python main.py --scenario mr        # Monotonic Reads (Email inbox, Slide 27)
python main.py --scenario baseline  # Baseline tắt bảo đảm (stale read anomaly)
python main.py --scenario stall     # Stall & phục hồi khi origin S1 bị crash
python main.py --test               # Chạy 10 bài kiểm thử tự động tích hợp
```

---

### 4. Kết quả mẫu (Stale-Replica Recovery Trace)

File log đầy đủ: [`logs/sample_trace.txt`](logs/sample_trace.txt).

Trích đoạn **Scenario 1 — Read-Your-Writes (khớp Slide 38)**:
```text
=== Scenario 1: Read-Your-Writes (Slide 38 trace) ===
[CLIENT] Write W1 (Profile Name = 'Alice') -> Sent to Server S1
[S1] Write ACK | Client V_write updated to (1, 0, 0)
[SYSTEM] Routing Client Read R1 to Server S2... S2 Clock = (0, 0, 0)
[PROXY] Validation Failed! S2 Clock (0, 0, 0) < Client V_write (1, 0, 0)
[PROXY] Fetching missing Write Set W1 from S1 -> Applying to S2...
[S2] State Updated to (1, 0, 0) | Read R1 Executed -> Returns 'Alice'
[CLIENT] Read-Your-Writes Guarantee Preserved!
```

Trích đoạn **Scenario 4 — Stall & Recovery khi `S1` crash**:
```text
=== Scenario 4: Stall & Recovery when origin S1 crashes ===
[CLIENT] Write W1 (Profile Name = 'Alice') -> Sent to Server S1
[S1] Write ACK | Client V_write updated to (1, 0, 0)
[SYSTEM] Fault injected: Server S1 crashed (in-flight propagation continues).
[SYSTEM] Routing Client Read R1 to Server S2... S2 Clock = (0, 0, 0)
[PROXY] Validation Failed! S2 Clock (0, 0, 0) < Client V_write (1, 0, 0)
[PROXY] Peer S1 unreachable; skipping.
[PROXY] Stalling request on S2 (up to 10 ticks) waiting for propagation...
[PROXY] Fetching missing Write Set W1 from S3 -> Applying to S2...
[S2] State Updated to (1, 0, 0) | Read R1 Executed -> Returns 'Alice'
[CLIENT] Read-Your-Writes Guarantee Preserved!
[SYSTEM] Recovered after 1 stall tick(s) -> 'Alice'
```

Kết quả **10/10 self-tests (`python main.py --test`)**:
```text
Running 10 self-tests...
  [PASS] VectorClock partial order & merge/dominates
  [PASS] Read-Your-Writes across S1 -> S2 (Slide 38)
  [PASS] Monotonic Reads across S1 -> S3 (Slide 27)
  [PASS] Incomparable/concurrent clock validation (Slide 31)
  [PASS] Stall & re-fetch after origin S1 crash
  [PASS] TimeoutError when write set is unreachable
  [PASS] Monotonic Writes & causal buffering (Slide 28)
  [PASS] Writes-Follow-Reads prevents orphan reply (Slide 30)
  [PASS] Lossy network (100% drop) repaired by active fetch
  [PASS] Baseline without guarantees exposes stale read
RESULT: 10/10 tests PASSED!
```

---

### 5. Báo cáo thiết kế

Xem chi tiết kiến trúc, toán học `VectorClock`, lưu ý thứ tự bán phần (Slide 31), cơ chế fetch/stall/recovery và bảng đối chiếu rubric tại: [`DESIGN_REPORT.md`](DESIGN_REPORT.md).

---

### 6. Ảnh chụp màn hình minh chứng (Screenshots)

Thư mục [`screenshots/`](screenshots/) dành để lưu ảnh chụp màn hình terminal thực tế sau khi chạy:

| File ảnh | Lệnh cần chụp | Nội dung minh chứng |
| :--- | :--- | :--- |
| `screenshots/01_ryw_slide38.png` | `python main.py --scenario ryw` | Trace Read-Your-Writes khớp Slide 38 |
| `screenshots/02_all_scenarios.png` | `python main.py` | Toàn bộ 4 kịch bản (RYW, MR, Baseline Anomaly, Stall & Recovery) |
| `screenshots/03_self_tests.png` | `python main.py --test` | Kết quả `10/10 tests PASSED!` |

<!-- Sau khi lưu ảnh vào screenshots/, bỏ dấu comment dưới đây và push lên GitHub:
#### 6.1. Kịch bản Read-Your-Writes (Slide 38)
![RYW Slide 38 Trace](screenshots/01_ryw_slide38.png)

#### 6.2. Toàn bộ 4 kịch bản mô phỏng
![All Scenarios](screenshots/02_all_scenarios.png)

#### 6.3. Kết quả kiểm thử tự động (10/10 PASS)
![Self Tests](screenshots/03_self_tests.png)
-->

---

### 7. Tài liệu tham khảo

* Lê Hà Thanh. *INT1405 — Distributed Systems, Lecture 07: Consistency Models* (Slides 27–32, 37–38). Khoa CNTT 2, PTITHCM.
* Tanenbaum, A. S., & van Steen, M. *Distributed Systems: Principles and Paradigms* (2nd Edition), Chapter 7 — Consistency and Replication.
