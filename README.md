# BÀI TẬP 08 (GIỮA KỲ) – DISTRIBUTED GOSSIP & QUORUM KEY-VALUE STORE SIMULATOR

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán (Nhóm 2) |
| Giảng viên hướng dẫn | Lê Hà Thanh |
| Họ và tên | Trần Ngọc Tiến |
| Mã sinh viên | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email trường | n23dccn062@student.ptithcm.edu.vn |

- **[Báo cáo Thiết kế Kiến trúc 2 trang (PDF)](Design_Report_Lab08.pdf)**
- **[Bài làm câu hỏi cuối Lecture 08 (PDF)](Cau_hoi_lecture08.pdf)**

## 2. Mô tả bài tập

### Đề bài gốc

> Lecture 08, slide 36–38, *Practical Lab Assignment: Distributed Gossip & Quorum Simulator* (*Group 2 – Midterm Exam Labs*)
>
> Architecture & Core Technical Task:
> 5 replica server processes (`S1..S5`) communicating via TCP/UDP sockets combining Gifford Quorums (`NR`, `NW`), 2s Push-Pull Anti-Entropy gossip, and Tombstones.
>
> Required Features:
> 1. Implement Gifford's Quorum voting (configurable `NR`, `NW`).
> 2. Implement Push-Pull Anti-Entropy gossip synchronization between replicas (periodic 2-second thread picking a random peer socket).
> 3. Implement Death Certificates (Tombstones) for deleted key-value entries (`key -> {value, version_number, is_tombstone}`).
>
> Quorum Query Protocol:
> - Client proxy sends read/write queries with specified `NR` and `NW` thresholds.
> - Read quorums inspect version numbers across responding replicas and return the object with the highest version.

### Diễn giải và mục tiêu

Bài tập giữa kỳ này kết hợp ba cơ chế cốt lõi để xây dựng kho lưu trữ khóa-giá trị có sao chép trên 5 máy chủ TCP socket (`S1..S5`):

- **Gifford Quorum Voting:** Cưỡng chế quy tắc giao nhau đọc–ghi (`NR + NW > N`) và ghi–ghi (`NW > N/2`), cho phép cấu hình động `NR`, `NW` và luôn chọn bản ghi có `version_number` lớn nhất khi đọc.
- **Push-Pull Anti-Entropy Gossip:** Luồng nền ở từng máy chủ chạy định kỳ 2,0 giây để trao đổi hai chiều với một nút ngẫu nhiên, đưa các nút cũ bắt kịp dữ liệu mới không cần điều phối viên trung tâm.
- **Tombstone (Death Certificate):** Đánh dấu xóa bằng `is_tombstone = True` kèm số phiên bản tăng dần để giải quyết triệt để nghịch lý *Erasure Paradox* trong quá trình lan truyền nền.

## 3. Cơ sở lý thuyết

| Khái niệm | Vai trò trong bài |
|---|---|
| Gifford Quorum (`NR`, `NW`) | Bảo đảm `NR + NW > N` (đọc luôn gặp ít nhất 1 nút ghi mới nhất) và `NW > N/2` (hai lần ghi luôn giao nhau). |
| Fault Tolerance | Số nút sập tối đa vẫn hoạt động: đọc `RFT = N - NR`, ghi `WFT = N - NW`. |
| Push-Pull Anti-Entropy | Hai nút trao đổi bản ghi theo cả hai chiều trong một lần liên hệ; hội tụ xấp xỉ `O(log N)` vòng, nhanh hơn Push-only ở giai đoạn cuối. |
| Tombstone & Erasure Paradox | Xóa bằng nhãn `{value: None, version_number: v+1, is_tombstone: True}` để ngăn nút cũ gửi lại dữ liệu đã xóa làm sống lại bản ghi. |

## 4. Thiết kế kiến trúc hệ thống

### Sơ đồ cụm 5 Replica `S1..S5`, Quorum và Gossip nền

```mermaid
flowchart TD
    P["QuorumClientProxy<br/>Gifford (NR, NW)"] -->|"Write NW=3 (Ver 1)"| S1["Replica S1<br/>TCP :port_1"]
    P -->|"Write NW=3 (Ver 1)"| S2["Replica S2<br/>TCP :port_2"]
    P -->|"Overlap Node (Ver 1)"| S3["Replica S3<br/>TCP :port_3"]
    P -.->|"Read NR=3"| S4["Replica S4<br/>TCP :port_4 (stale)"]
    P -.->|"Read NR=3"| S5["Replica S5<br/>TCP :port_5 (stale)"]
    S3 <-->|"Push-Pull Gossip (2.0s)"| S4
    S4 <-->|"Push-Pull Gossip (2.0s)"| S5
```

### Trình tự ghi Quorum, đồng bộ Gossip và xóa Tombstone (`user1`)

```mermaid
sequenceDiagram
    participant C as QuorumClientProxy
    participant S1 as S1, S2, S3
    participant S4 as S4, S5
    C->>S1: Write user1='Bob' (NW=3, Ver 1)
    S1-->>C: ACK Ver 1 (S4, S5 stale Ver 0)
    C->>S4: Read user1 (NR=3: S4, S5, S3)
    C->>S1: Read user1 (S3 returns Ver 1)
    S1->>S4: Push-Pull Anti-Entropy (2.0s)
    S4-->>S1: Converged to 'Bob' (Ver 1)
    C->>S1: Delete user1 (Tombstone Ver 2, NW=3)
    S4->>S1: Stale S4 (Ver 1) Push-Pull with S1 (Ver 2*)
    S1-->>S4: Update S4 to Tombstone Ver 2 (no resurrection)
```

| Thành phần | Mã nguồn | Trách nhiệm |
|---|---|---|
| TCP RPC & Logger | `gossip_rpc.py` (`ThreadingRPCServer`, `send_rpc`, `QueueLogger`) | Đóng khung 4 byte + JSON UTF-8, phục vụ kết nối song song và ghi log an toàn luồng. |
| Máy chủ Replica | `replica_node.py` (`ReplicaNode`, `GossipCluster`, `is_newer_entry`) | Lưu `key -> {value, version_number, is_tombstone}`, xử lý `READ/WRITE/DELETE/PUSH_PULL_SYNC` và chạy luồng gossip 2,0s. |
| Proxy biểu quyết | `quorum_proxy.py` (`validate_quorum`, `QuorumClientProxy`) | Kiểm tra bất đẳng thức Gifford, tăng phiên bản khi ghi/xóa và chọn phiên bản cao nhất khi đọc. |
| Kịch bản & Kiểm thử | `demo.py`, `test_lab08.py` | Chạy 7 kịch bản (gồm benchmark 50 lần lặp) và 13 kiểm thử tích hợp TCP. |

## 5. Thiết kế giao tiếp, Gossip và xử lý Tombstone

- **Cấu trúc bản ghi:** `{"value": Any, "version_number": int, "is_tombstone": bool}`.
- **Quy tắc hợp nhất (`is_newer_entry`):** Ưu tiên `version_number` lớn hơn. Trường hợp bằng nhau (hiếm gặp khi xung đột cùng version), bản ghi có `is_tombstone = True` được ưu tiên để tránh phục sinh dữ liệu đã xóa.
- **Push-Pull Anti-Entropy:** Mỗi `2.0` giây, nút khởi phát chọn ngẫu nhiên một peer đang biết, gửi bảng trạng thái cục bộ qua RPC `PUSH_PULL_SYNC`. Peer cập nhật các khóa mới hơn (chiều Push) và trả về các khóa mà peer giữ phiên bản cao hơn (chiều Pull) ngay trong cùng phản hồi.
- **Quorum Write / Delete / Read:** Trước khi ghi hoặc xóa, proxy thăm dò ít nhất `NW` nút sống để lấy `max_ver`, tăng lên `max_ver + 1` rồi mới ghi tới `NW` nút. Khi đọc, proxy thu thập `NR` phản hồi và trả về bản ghi có phiên bản cao nhất (`DELETED` nếu bản ghi thắng cuộc là tombstone).

Trong demo 6–7, mỗi replica chạy ở một PID riêng với cổng TCP do hệ điều hành cấp. Pipe dùng để khởi động, phân phối địa chỉ và điều khiển kịch bản. Proxy đọc/ghi và các replica đồng bộ dữ liệu qua TCP. Demo 2–4 cũng dùng năm cổng TCP, với các replica chạy theo luồng trong cùng tiến trình để có thể dừng và quan sát từng bước.

**Khi hai lần ghi trùng phiên bản**, tombstone thắng bản sống. Nếu cả hai đều là bản sống, proxy và replica đều so sánh chuỗi JSON của giá trị (khóa object sắp xếp trước), lấy chuỗi lớn hơn theo thứ tự từ điển. Đây là cách phân xử tất định; thứ tự đó không cho biết lần ghi nào xảy ra sau theo thời gian thực. Proxy chỉ tính ACK từ các replica phân biệt thực sự đang giữ bản đề xuất. Một thao tác thiếu ACK có thể đã đến một phần cụm.

**Phạm vi quorum và xóa.** Các bất đẳng thức áp dụng cho cùng cấu hình trong một đợt đọc/ghi. Nếu đổi sang cấu hình có tập đọc nhỏ hơn, cần để phiên bản đã ghi hội tụ trước khi dựa vào cấu hình mới. Dữ liệu và tombstone nằm trong RAM. Thử nghiệm ngắt kết nối giữ lại dữ liệu cũ của replica. Chương trình giữ tombstone để cả nút trở lại muộn cũng học được quyết định xóa.

Phân tích chi tiết hội tụ `O(log N)`, so sánh *Push-only* với *Push-Pull* và cơ chế dọn rác tombstone (*gc_grace_seconds*) nằm trong **[Design_Report_Lab08.pdf](Design_Report_Lab08.pdf)**.

## 6. Công nghệ sử dụng

- **Python 3.10+ (thư viện chuẩn):** `socket`, `socketserver`, `threading`, `queue`, `json`, `struct`, `random`, `math`, `copy`, `unittest`.
- **GitHub Actions:** Chạy unittest và demo bằng Python 3.11 trên Ubuntu qua `.github/workflows/macos.yml`.

## 7. Cấu trúc thư mục

```text
INT1405-Lab08/
├── gossip_rpc.py                 # TCP framing 4 byte + JSON và QueueLogger
├── replica_node.py               # ReplicaNode (S1..S5), GossipCluster, luồng Push-Pull 2s
├── quorum_proxy.py               # Kiểm tra Gifford và QuorumClientProxy (NR, NW)
├── process_demo.py              # Cụm năm tiến trình TCP (kịch bản 6 và 7)
├── demo.py                       # 7 kịch bản trình diễn + benchmark Push-only vs Push-Pull
├── test_lab08.py                 # 13 kiểm thử tích hợp trên TCP socket thật
├── results/
│   ├── demo_trace.txt            # Log thực thi đầy đủ của demo.py
│   ├── unit_tests.txt            # Log chạy 13 kiểm thử tự động
│   └── gossip_benchmark.json     # Số liệu đo hội tụ Push-only / Push-Pull (50 lần/N)
├── screenshots/                  # 6 ảnh chụp màn hình terminal nền đen chữ trắng
├── Design_Report_Lab08.pdf       # Báo cáo thiết kế kiến trúc 2 trang (A4, trắng đen)
├── Cau_hoi_lecture08.pdf         # Bài làm câu hỏi cuối Lecture 08
├── .github/workflows/macos.yml
└── README.md
```

## 8. Hướng dẫn cài đặt

Cài đặt [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chỉ dùng thư viện chuẩn của Python, không cần cài thêm gói ngoài.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab08.git
cd INT1405-Lab08
```

## 9. Hướng dẫn chạy chương trình

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy 7 kịch bản demo và benchmark | `py demo.py` | `python3 demo.py` |
| Chạy bộ kiểm thử tích hợp | `py -m unittest -v` | `python3 -m unittest -v` |

Mỗi lần chạy `demo.py` sẽ cập nhật lại [results/demo_trace.txt](results/demo_trace.txt) và [results/gossip_benchmark.json](results/gossip_benchmark.json).

## 10. Kết quả thực nghiệm

### Kịch bản 1 & 2. Kiểm tra Gifford Quorum và hội tụ Push-Pull 2 giây

Các cấu hình `(5,3,3)`, `(5,2,4)`, `(5,1,5)` và `(7,3,5)` đều hợp lệ; `(5,2,2)` bị từ chối vì vi phạm cả hai quy tắc. Sau khi ghi `user1='Bob' (Ver 1)` lên `S1, S2, S3`, dù `S4, S5` còn ở `Ver 0`, thao tác đọc Quorum trên `[S4, S5, S3]` vẫn trả đúng `'Bob' (Ver 1)`. Luồng Push-Pull nền 2 giây đưa cả 5 nút về trạng thái thống nhất qua các lượt trao đổi với peer ngẫu nhiên.

![Gifford Quorum và hội tụ Push-Pull 2 giây](screenshots/01_quorum_and_gossip.png)

### Kịch bản 3. Xóa Tombstone (`Ver 2`) và chống Erasure Paradox

Sau khi xóa `user1` với `NW=3`, ba nút `S1..S3` lưu `TOMB(Ver2)` còn `S4, S5` vẫn giữ `Bob(Ver1)`. Đọc Quorum trên `[S4, S5, S3]` trả về `DELETED`. Khi nút cũ `S4 (Ver 1 live)` chủ động khởi phát Push-Pull với `S1 (Tombstone Ver 2)`, `S1` không bị hồi sinh `'Bob'` mà `S4` được cập nhật sang Tombstone `Ver 2`; sau các lượt gossip tiếp theo, toàn bộ 5 nút đều hội tụ về `TOMB(Ver2)`.

![Xóa Tombstone và chống Erasure Paradox](screenshots/02_tombstone_and_erasure.png)

### Kịch bản 4 & 5. Chịu lỗi sập nút và benchmark Push-Only vs Push-Pull

Với `(N=5, NR=3, NW=3)`, khi tắt `S4, S5`, cụm vẫn ghi và đọc `profile='Alice'` thành công; khi tắt thêm `S3` (vượt ngưỡng chịu lỗi 2 nút), proxy ném đúng `QuorumError`. Khởi động lại `S3, S4, S5`, dữ liệu hội tụ qua các lượt trao đổi với peer ngẫu nhiên. Ở phần benchmark (50 lần lặp mỗi `N`), **Push-Pull** bám sát `log2(N)` và nhanh hơn **Push-only** từ `36.6%` đến `50.4%`.

![Chịu lỗi sập nút và benchmark hội tụ](screenshots/03_fault_tolerance_and_bench.png)

### Kịch bản 6. Một lượt trao đổi đi cả hai chiều

Chạy riêng hai kịch bản cuối bằng `py process_demo.py` trên Windows hoặc `python3 process_demo.py` trên macOS/Linux. Năm PID và cổng TCP xuất hiện ở đầu trace. S1 có khóa `left`, S4 có `right`. Hai nút còn giữ hai giá trị khác nhau của `colour` cùng phiên bản 1. Trong một lượt trao đổi chỉ định để dễ quan sát, S1 đẩy `left` và nhận lại `right` cùng `colour`. Cả hai đọc được `red`.

![Hai chiều push và pull giữa hai PID](screenshots/05_bidirectional_tie.png)

### Kịch bản 7. Replica ngắt mạng bỏ lỡ lệnh xóa

S5 ngắt TCP khi còn giữ `ticket='open'` phiên bản 1. S1–S3 xác nhận xóa ở phiên bản 2. Khi S5 trở lại, proxy đọc S5, S4 và S3: tombstone của S3 thắng hai bản sống cũ. Sau đó bật gossip ngẫu nhiên chu kỳ 2 giây; chương trình đọc trực tiếp cả năm cổng để xác nhận mọi replica đều giữ tombstone phiên bản 2. Thời gian hội tụ quan sát được phụ thuộc vào các cặp peer và lịch luồng.

![Đọc quorum và sự lan truyền tombstone khi S5 trở lại](screenshots/06_disconnected_delete.png)

### Kết quả unittest

![Kết quả kiểm thử tự động](screenshots/04_unit_tests.png)

## 11. Kiểm thử và xử lý ngoại lệ

Bộ [13 kiểm thử tích hợp](test_lab08.py) được ghi lại sau khi chạy ([log kiểm thử](results/unit_tests.txt) · [Workflow CI trên Ubuntu](.github/workflows/macos.yml)):

| Mã | Nội dung kiểm thử | Mong đợi | Trạng thái |
|---|---|---|---|
| TC01 | Kiểm tra quy tắc Gifford | `(5,3,3)` và `(7,3,5)` đạt; `(5,2,2)`, `(5,4,2)`, `(5,2,3)` ném `ValueError` | Đạt |
| TC02 | Cấu hình động `NR`, `NW` | Chạy `(1,5)` rồi đổi sang `(2,4)` lúc runtime, đọc đúng `Ver 2` | Đạt |
| TC03 | Chọn phiên bản cao nhất khi đọc | Tiêm `S1=Ver1, S2=Ver3, S3=Ver2`, Quorum Read chọn `S2 (Ver 3)` | Đạt |
| TC04 | Gossip định kỳ thật mỗi 2,0s | Bật luồng nền 2s giúp `S4, S5` tự hội tụ lên `Bob (Ver 1)` | Đạt |
| TC05 | Trao đổi hai chiều Push-Pull | Một RPC `S1 <-> S2` vừa đẩy khóa `a` vừa kéo khóa `b` | Đạt |
| TC06 | Xóa Tombstone và đọc Quorum | Đọc `[S4, S5, S3]` trả `is_tombstone=True`, `value=None` | Đạt |
| TC07 | Chống Erasure Paradox & tạo lại | `S4` cũ sync `S1` không hồi sinh `Bob`; ghi lại tăng lên `Ver 3` | Đạt |
| TC08 | Chịu lỗi sập nút và phục hồi | 2 nút sập vẫn đạt; 3 nút sập báo `QuorumError`; bật lại bắt kịp | Đạt |
| TC09 | Tie-break & ưu thế Push-Pull | Bằng version ưu tiên tombstone; `Push-Pull < Push-only` tại `N=64` | Đạt |
| TC10 | Ngưỡng sai kiểu, danh sách trùng hoặc sai ID | Từ chối trước khi ghi | Đạt |
| TC11 | Replica giữ bản mới hơn đề xuất ghi hoặc xóa | Phản hồi từ chối không tính vào NW | Đạt |
| TC12 | Bản sống bằng version nhưng khác giá trị, sau đó có tombstone cùng version | Các replica dùng cùng quy tắc phân xử | Đạt |
| TC13 | Năm PID, S5 ngắt kết nối trong lúc xóa | Hai chiều gossip và hội tụ tombstone qua TCP | Đạt |

## 12. Kết luận

Ở cấu hình (5, 3, 3), một lượt đọc gồm hai bản cũ và một tombstone vẫn trả kết quả đã xóa. Push-Pull đưa tombstone đến cả S5 sau khi nút này nối lại. [Nhật ký demo](results/demo_trace.txt) ghi kết quả qua TCP; [bảng benchmark](results/gossip_benchmark.json) đo số vòng trong mô phỏng đồng bộ, với 50 lần lặp cho mỗi kích thước cụm.
