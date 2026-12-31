# BÁO CÁO THIẾT KẾ (DESIGN REPORT)
## Lecture 07: Client-Centric Session Proxy Simulator

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Học phần** | INT1405 — Hệ thống Phân tán |
| **Chương** | Lecture 07: Consistency Models (Slides 27–32, 37–38) |
| **Sinh viên** | Nguyễn Quốc Dương |
| **Mã sinh viên** | `N23DCCN150` |
| **Email trường** | `n23dccn150@student.ptithcm.edu.vn` |
| **Mã nguồn** | [`main.py`](main.py) (100% Python 3.11+ Standard Library, không phụ thuộc package ngoài) |

---

## 1. Tổng quan & Kiến trúc hệ thống

Hệ thống mô phỏng một **Client-Centric Session Proxy** đứng trung gian giữa các ứng dụng client và **3 bản sao cơ sở dữ liệu phân tán (`S1`, `S2`, `S3`)**. Toàn bộ mô phỏng được gói gọn trong một file duy nhất `main.py` gồm 5 thành phần cốt lõi:

```text
               +-----------------------+
               |  Client Applications  |
               +-----------+-----------+
                           | Write / Read
                           v
               +-----------------------+
               |     SessionProxy      |
               | - Tracks (V_read,     |
               |          V_write)     |
               | - Validates V_server  |
               | - Fetches Write Sets  |
               | - Stalls on network   |
               +-----------+-----------+
                           |
       +-------------------+-------------------+
       |                   |                   |
       v                   v                   v
 +------------+      +------------+      +------------+
 | Replica S1 | <==> | Replica S2 | <==> | Replica S3 |
 | Clock V_S1 |      | Clock V_S2 |      | Clock V_S3 |
 +------------+      +------------+      +------------+
       ^                   ^                   ^
       +-------------------+-------------------+
                    SimulatedNetwork
          (Per-link delay ticks, message drop)
```

| Thành phần trong `main.py` | Trách nhiệm chính |
| :--- | :--- |
| `VectorClock` | Vector timestamp bất biến kích thước $N = 3$ với đầy đủ phép toán thứ tự bán phần (`increment`, `merge`, `dominates`, `happens_before`, `concurrent_with`). |
| `Write`, `ClientSession`, `Guarantee` | Cấu trúc dữ liệu cho phần tử write set, phiên làm việc `(V_read, V_write)` của từng client và enum 4 bảo đảm nhất quán hướng client. |
| `Replica` | Kho key-value duy trì vector clock cục bộ, nhật ký write theo từng origin (`_logs`), bộ đệm nhân quả (`_pending`) và quy tắc Last-Writer-Wins (`order_key = (sum(ts), origin)`). |
| `SimulatedNetwork` | Mô phỏng lan truyền bất đồng bộ theo đồng hồ logic (`ticks`), hàng đợi ưu tiên (`heapq`), độ trễ riêng từng liên kết (`set_link_delay`) và xác suất mất gói (`drop_probability`). |
| `SessionProxy` | Quản lý phiên client, kiểm tra độ mới của replica trước mọi thao tác đọc/ghi, chủ động kéo write set còn thiếu từ các peer và stall chờ lan truyền khi cần. |

---

## 2. Vector Clock & Theo dõi Session Vectors (40% Rubric)

### 2.1. Biểu diễn và đại số `VectorClock`
Mỗi replica lưu một vector độ dài 3: $V = (v_0, v_1, v_2)$, tương ứng với `S1`, `S2`, `S3`. Thành phần $v_j$ là số lượng write khởi phát từ replica $j$ mà bản sao hiện tại đã áp dụng theo đúng thứ tự nhân quả.

* **Increment (khi ghi cục bộ tại replica $i$):** $V[i] \leftarrow V[i] + 1$.
* **Merge (lấy cận trên nhỏ nhất):** $(A \sqcup B)[k] = \max(A[k], B[k])$ với mọi $k$.
* **Dominates ($A \ge B$):** $\forall k: A[k] \ge B[k]$.
* **Happens-Before ($A < B$):** $(B \ge A) \land (A \neq B)$.
* **Concurrent / Incomparable ($A \parallel B$):** $\neg(A \ge B) \land \neg(B \ge A)$.

### 2.2. Cập nhật `V_read` và `V_write` theo phiên (`ClientSession`)
Khi client bắt đầu phiên (`open_session`), proxy khởi tạo:
$$V_{read} = (0, 0, 0), \qquad V_{write} = (0, 0, 0)$$

* **Sau khi thao tác Write thành công (nhận Write ACK từ server với timestamp `write.ts`):**
  $$V_{write} \leftarrow \text{merge}(V_{write}, \text{write.ts})$$
* **Sau khi thao tác Read trả về bản ghi có timestamp `entry.ts`:**
  $$V_{read} \leftarrow \text{merge}(V_{read}, \text{entry.ts})$$
  Nếu key chưa tồn tại (`entry is None`), `V_read` giữ nguyên. Nếu request thất bại do `TimeoutError`, session vector không bị thay đổi.

---

## 3. Thực thi các bảo đảm hướng Client (30% Rubric)

Trước khi chuyển tiếp yêu cầu tới replica $S_i$, hàm `_requirement()` hợp nhất (merge) các session vector của những bảo đảm đang được bật:

| Bảo đảm (Guarantee) | Thao tác | Vector yêu cầu $V_{req}$ | Dị thường được ngăn chặn |
| :--- | :---: | :---: | :--- |
| **Monotonic Reads** *(bắt buộc, Slide 27)* | `read` | $V_{read}$ | Đọc lùi phiên bản khi chuyển replica (ví dụ hộp thư mất email khi refresh). |
| **Read-Your-Writes** *(bắt buộc, Slide 29)* | `read` | $V_{write}$ | Không thấy cập nhật do chính mình vừa ghi (ví dụ đổi Profile Name / mật khẩu). |
| **Monotonic Writes** *(mở rộng, Slide 28)* | `write` | $V_{write}$ | Write phụ thuộc đến trước write gốc (ví dụ app binary trước C library). |
| **Writes-Follow-Reads** *(mở rộng, Slide 30)* | `write` | $V_{read}$ | Ghi phản hồi xuất hiện khi bài viết gốc chưa tới (orphan reply). |

### Lưu ý quan trọng về thứ tự bán phần (Slide 31)
Bước 4 trên Slide 31 viết điều kiện stall là $V_{server} < V_{read}$. Tuy nhiên, vì vector clock chỉ là **thứ tự bán phần** (*partial order*), hai clock có thể **không so sánh được** ($V_{server} \parallel V_{read}$), ví dụ `S2 = (0, 1, 0)` và `V_read = (1, 0, 0)`. Trong trường hợp đó `S2` vẫn chưa áp dụng write trên `S1` nên **vẫn phải bị chặn**. Vì vậy `SessionProxy._ensure_fresh()` kiểm tra:

```python
if replica.clock.dominates(required):
    return False
```

Khi xác thực thất bại, hàm `_relation()` in chính xác ký hiệu `<` hoặc `||` vào console trace. Test `Incomparable/concurrent clock validation (Slide 31)` trong `main.py --test` kiểm chứng riêng trường hợp này.

---

## 4. Cơ chế Fetch Write Sets, Stall & Phục hồi (20% Rubric)

Khi `replica.clock.dominates(required)` là `False`:

1. **Ghi log thất bại xác thực:**
   ```text
   [PROXY] Validation Failed! S2 Clock (0, 0, 0) < Client V_write (1, 0, 0)
   ```
2. **Chủ động kéo write set còn thiếu (`_fetch_missing`):**
   * Duyệt các peer khả dụng khác replica đích.
   * Gọi `peer.missing_for(target.clock)` để trích xuất các write đã áp dụng trên peer nhưng `target` chưa thấy, sắp xếp theo `order_key` để tôn trọng quan hệ nhân quả.
   * Nếu một peer đang crash (`RuntimeError`), proxy bỏ qua và in cảnh báo:
     `[PROXY] Peer S1 unreachable; skipping.`
   * Áp dụng write set qua `target.receive_many(missing)` — cơ chế bộ đệm nhân quả (`_pending` + `_is_deliverable`) đảm bảo chỉ áp dụng khi đủ phụ thuộc FIFO và causal, đồng thời loại trùng (idempotent).
3. **Stall và thử lại theo `max_stall_ticks`:**
   * Nếu sau lượt kéo đầu tiên mà `target.clock` vẫn chưa thống trị `required` (ví dụ node gốc `S1` bị crash trong khi gói tin vẫn đang bay trên mạng tới `S3`), proxy in:
     `[PROXY] Stalling request on S2 (up to 10 ticks) waiting for propagation...`
   * Tăng thời gian logic `self._network.tick()` từng bước (mặc định tối đa `max_stall_ticks = 10`), sau mỗi tick thử `_fetch_missing()` lại.
4. **Hết ngân sách chờ (`TimeoutError`):**
   * Nếu hết `max_stall_ticks` mà replica vẫn không đạt `required`, proxy ném `TimeoutError` và giữ nguyên session vector `(V_read, V_write)` của client.

---

## 5. Phân tích Execution Trace thực tế

Toàn bộ kết quả chạy thật được lưu tại [`logs/sample_trace.txt`](logs/sample_trace.txt).

### 5.1. Scenario 1 — Read-Your-Writes (khớp Slide 38)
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

### 5.2. Scenario 2 — Monotonic Reads (Slide 27)
`user` đọc `inbox` tại `S1` thấy `'Version 2 (5 emails)'` (`V_read = (2, 0, 0)`), sau đó chuyển sang `S3` vốn mới chỉ nhận `W1` (`S3 Clock = (1, 0, 0)`). Proxy phát hiện `S3 < V_read`, kéo `W2` từ `S1` sang `S3` và trả về đúng `'Version 2 (5 emails)'`.

### 5.3. Scenario 3 — Baseline không bật bảo đảm
Cùng kịch bản với Scenario 1 nhưng `enforced_guarantees = frozenset()`: `R1` đọc tại `S2` trả về `None` — minh chứng dị thường *stale read* khi không có session proxy.

### 5.4. Scenario 4 — Stall & Recovery khi `S1` crash
`S1` phát tán `W1` với độ trễ `S1 -> S2 = 10` ticks và `S1 -> S3 = 1` tick, sau đó `S1` bị crash. Khi client đọc trên `S2`, proxy bỏ qua `S1` (không thể truy cập), **stall** chờ 1 tick để `W1` kịp tới `S3`, rồi kéo `W1` từ `S3` sang `S2` và trả về `'Alice'`.

---

## 6. Kiểm thử tự động (`python main.py --test`)

10/10 bài kiểm thử tích hợp trong `run_self_tests()` (`main.py`) đều đạt **`[PASS]`**:

1. `VectorClock partial order & merge/dominates`
2. `Read-Your-Writes across S1 -> S2 (Slide 38)`
3. `Monotonic Reads across S1 -> S3 (Slide 27)`
4. `Incomparable/concurrent clock validation (Slide 31)`
5. `Stall & re-fetch after origin S1 crash`
6. `TimeoutError when write set is unreachable`
7. `Monotonic Writes & causal buffering (Slide 28)`
8. `Writes-Follow-Reads prevents orphan reply (Slide 30)`
9. `Lossy network (100% drop) repaired by active fetch`
10. `Baseline without guarantees exposes stale read`

---

## 7. Đối chiếu Rubric chấm điểm (Lecture 07 — Slide 38)

| Tiêu chí | Trọng số | Cách đáp ứng trong dự án |
| :--- | :---: | :--- |
| **Session Vector Tracking & Validation Logic** | 40% | `VectorClock` bất biến với `increment`, `merge`, `dominates`, `happens_before`, `concurrent_with`; theo dõi `(V_read, V_write)` trong `ClientSession` và kiểm tra `not dominates` (xử lý cả `<` lẫn `||`). |
| **Monotonic Reads & Read-Your-Writes Enforcement** | 30% | Bảo đảm MR (Scenario 2) và RYW (Scenario 1) xuyên suốt các lần chuyển đổi replica (`S1 -> S2`, `S1 -> S3`); mở rộng thêm MW & WFR với bộ đệm nhân quả. |
| **Stale Replica Write-Set Fetching & Recovery** | 20% | Kéo write set thiếu từ peer khả dụng, bỏ qua peer crash, stall tối đa `max_stall_ticks` chờ lan truyền (Scenario 4), sửa lỗi mạng mất gói 100%, ném `TimeoutError` an toàn khi không thể phục hồi. |
| **Code Documentation & Design Report** | 10% | Code gọn gàng trong 1 file `main.py` có docstring/chú thích rõ ràng; `README.md`, `logs/sample_trace.txt` và `DESIGN_REPORT.md` đầy đủ, khớp 100% mã nguồn. |

---

## 8. Tài liệu tham khảo

* Lê Hà Thanh. *INT1405 — Distributed Systems, Lecture 07: Consistency Models* (Slides 27–32, 37–38). Khoa CNTT 2, PTITHCM.
* Tanenbaum, A. S., & van Steen, M. *Distributed Systems: Principles and Paradigms* (2nd Edition), Chapter 7 — Client-Centric Consistency Models.
