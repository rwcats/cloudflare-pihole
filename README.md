# Hana Domain Sync

> Gom blocklist domain từ nhiều nguồn → khử trùng lặp → đẩy vào **Cloudflare Gateway Blocklist**, tự động mỗi 12 giờ. Chạy trọn vẹn trên gói **Workers Free**.

Đây là bản chuyển đổi từ hai script Python (`locdomain.py`, `tailencf.py`) sang kiến trúc serverless: **Cloudflare Worker** + **Cloudflare Workflows** + **Cloudflare D1** + **Workers KV**. Không cần máy chủ riêng, không cần cron ngoài — mọi thứ nằm trong một Worker duy nhất.

**Khả năng chính**

- 📥 Đọc **14 nguồn** hosts/ABP/wildcard, trích domain sạch (bỏ IP, host rác, comment inline)
- 🚫 **Đồng bộ 2 chiều** với Cloudflare — sửa tay trên Dashboard (thêm/xóa domain, xóa list) sẽ tự được bồi hoàn ở lần sync kế tiếp
- 🪣 Khử trùng lặp bằng **64 bucket FNV-1a**, gom **290,000+ domain** vào **291 list × 1,000**
- 🛍️ Tách **whitelist** (dòng `@@`) thành Gateway rule *Allow*, tách regex thành rule *Block*
- 🔗 **Tự nối chuỗi**: mỗi Workflow instance giữ ≤ 35 subrequests (cap Free là 50), hết ngân sách thì chuyển cursor sang instance mới
- 🛡️ Guard dữ liệu: D1 hỏng → **abort**, không bao giờ xóa sạch Cloudflare
- 🔔 Cảnh báo lỗi qua **Telegram**
- ⏰ **Cron Trigger 12 giờ** (cơ chế này có trên gói Free, khác với `schedules` của Workflows vốn chỉ có ở Paid)

**Kiến trúc**

```
14 URL (KV) ──► fetch ──► parse ──► build_buckets ──► Cloudflare Gateway
               128 KB    hosts/ABP   dedupe 64 bucket   291 list × 1.000
                  └──────────┴────── D1 ──────┘
              desired_buckets · applied_buckets · cf_list_chunks
```

Pipeline 12 phase, tự chain khi hết ngân sách subrequests:

```
init → fetch_sources → parse_sources → commit_sources → build_buckets
     → sync_cf_lists_meta → sync_cf_list_items → reconcile_applied
     → apply_ops → clean_empty → sync_policies → finalize
```

**Cấu trúc dự án**

```
worker/
├── src/
│   ├── index.ts              # HTTP API + handler scheduled() (cron)
│   ├── workflow.ts           # entry point Workflow, bắt lỗi → báo Telegram
│   ├── free-sync-runner.ts   # orchestrator 12 phase (chế độ Free, mặc định)
│   ├── sync-runner.ts        # orchestrator chế độ Paid
│   ├── cloudflare-api.ts     # client Gateway API + ngân sách subrequest
│   ├── db.ts / db-free.ts    # truy vấn D1 (paid / free chunked)
│   ├── parser.ts             # trích domain, whitelist, regex
│   ├── sync-planner.ts       # bucket FNV-1a, diff, precedence, chunking
│   ├── sources-kv.ts         # danh sách nguồn lưu ở KV
│   └── notify.ts             # gửi cảnh báo Telegram
├── migrations/               # 0001 init · 0002 seed · 0003 free chunks · 0004 mirror deltas
├── test/                     # 35 test (node:test) + fixtures/
└── wrangler.jsonc            # cấu hình Worker, cron, biến
```

**Test:** `npm test` — 35 test bao gồm mô phỏng đầy đủ CF API (300 list, ngân sách subrequest, đồng bộ 2 chiều, cảnh báo Telegram, phân trang).

Mặc định dự án chạy ở **chế độ Workers Free (`FREE_TIER_MODE = "true"`)** và hỗ trợ tối đa **`MAX_MANAGED_LISTS = 300`** list (300 × 1,000 = **300,000 domain**). Nếu sau này nâng lên Workers Paid, chỉ cần đổi `FREE_TIER_MODE = "false"` trong `wrangler.jsonc`.

## Thiết kế tối ưu cho Workers Free + Workflows Free + D1 Free

| Giới hạn Free của Cloudflare | Cách mã nguồn xử lý |
| --- | --- |
| **50 external subrequests / Workflow instance** | `free-sync-runner.ts` tự giới hạn mỗi instance ≤ **35** external subrequests (`SubrequestBudget`), sau đó tự nối chuỗi (`DOMAIN_SYNC_WORKFLOW.create(...)`) sang instance mới kèm cursor trong D1 (`workflow_jobs`). Ngân sách được **ép thực thi trước MỌI lần fetch** (kể cả retry 429/5xx và pagination) qua `SubrequestBudgetExhaustedError` — khi hết ngân sách, phase (`sync_cf_lists_meta`, `sync_cf_list_items`, `clean_empty`, `sync_policies`) bắt lỗi và tự chain sang instance thay vì để runtime ném lỗi `Too many subrequests by single Worker invocation`. |
| **100,000 D1 rows written / ngày** | Gom nhiều domain vào **1 dòng D1** (bảng `0003_free_tier_chunks.sql`): **64 bucket** cho `desired_buckets`/`applied_buckets`, **1 dòng / Gateway list** trong `cf_list_chunks` (tối đa 300 dòng), và **1,000 domain / dòng** trong `pending_domain_batches`. |
| **5,000,000 D1 rows read / ngày** | So sánh `If-None-Match` / `If-Modified-Since` / `SHA-256` nguồn + hash từng bucket; tìm list cần xóa bằng `instr()` ngay trong SQLite. |
| **3,000 Workflow steps / ngày** | Gom bucket (4 bucket/step), gom raw chunk (25 chunk/instance), nối chuỗi gọn qua các phase (`init` → `fetch_sources` → `parse_sources` → `commit_sources` → `build_buckets` → `sync_cf_lists_meta` → `sync_cf_list_items` → `reconcile_applied` → `apply_ops` → `clean_empty` → `sync_policies` → `finalize`). |
| **10 ms CPU / step** | Tách file nguồn theo ranh giới `\n` mỗi **128 KB** (`RAW_CHUNK_BYTES`) để parse dần, và chia **64 FNV-1a buckets** (`DEDUPE_BUCKETS`, ~4,500 domain/bucket) để dedupe/sort/diff nhẹ CPU. |
| **1 MiB / step output** | Mọi `step.do()` chỉ trả metadata/số lượng nhỏ; toàn bộ dữ liệu lưu ở D1. |
| **Giới hạn 300 list** | `MAX_MANAGED_LISTS = "300"` × `LIST_ITEM_LIMIT = "1000"` = 300,000 domain; tự chặn sạch nếu vượt trần. |

> **2 lưu ý thực tế quan trọng trên gói Free:**
> 1. **Quota Gateway Lists ở cấp tài khoản Cloudflare**: mặc định Cloudflare Zero Trust chỉ cấp **300 lists/account** (1,000 item/list Standard, 5,000 Enterprise). Code đã nâng giới hạn lên **300 lists**, nhưng **tài khoản Cloudflare của bạn cũng phải được cấp quota ≥ 300 lists** thì API mới cho tạo list #101–#300 (hoặc nâng `LIST_ITEM_LIMIT = 5000` nếu dùng Enterprise).
> 2. **10 ms CPU khi tải file nguồn rất lớn**: dù bước parse đã chia 128 KB và dedupe theo 64 bucket, bước tải `response.text()` và cắt chuỗi của một file nguồn cực lớn (~4–6 MB) đôi khi vẫn có thể chạm sát ngưỡng 10 ms CPU trên Workers Free. Nếu gặp lỗi `exceededCpu` (Error 1102) cho một URL quá lớn, hãy tách file nguồn đó nhỏ hơn hoặc chuyển `FREE_TIER_MODE = "false"` trên Workers Paid.

## Ánh xạ từ Python sang D1

| File Python cũ | Bảng D1 (Paid mode) | Bảng D1 (Free mode - mặc định) |
| --- | --- | --- |
| `listurl.txt` | `sources` | `sources` |
| `listdomain.txt` | `source_domains` → `desired_domains` | `source_bucket_chunks` → `desired_buckets` / `applied_buckets` |
| `domainloi.txt` | `source_malformed` → `malformed_lines` | `source_malformed_chunks` → `malformed_lines` |
| `cloudflare_state.json` | `cf_lists` + `cf_list_items` | `cf_list_chunks` (1 dòng / list, tối đa 300 dòng) |
| `regex_state.json` | `cf_policies` | `cf_policies` |
| `sync_counter.json` | `sync_state` | `sync_state` |
| `failed_changes.json` | `failed_changes` | `failed_changes` |
| `hana_sync.log` | `sync_runs` + `sync_logs` | `sync_runs` + `sync_logs` + `workflow_jobs` |

> Ghi chú: `boqua.txt` không được đọc bởi `locdomain.py` hay `tailencf.py`, nên không nằm trong luồng đồng bộ.

## Biến cấu hình chính (`wrangler.jsonc`)

- `FREE_TIER_MODE`: `"true"` (mặc định, nối chuỗi + chunk D1) hoặc `"false"` (chế độ Paid)
- `MAX_MANAGED_LISTS`: `"300"`
- `LIST_ITEM_LIMIT`: `"1000"` (nếu Enterprise 5,000/list thì có thể nâng lên `"5000"`)
- `MAX_DOMAIN_COUNT`: `"300000"`
- `MAX_EXTERNAL_SUBREQUESTS_PER_INSTANCE`: `"35"` (chừa biên an toàn dưới mức 50 của Free)
- `DEDUPE_BUCKETS`: `"64"`
- `RAW_CHUNK_BYTES`: `"131072"` (128 KB)
- `MAX_CHAIN_DEPTH`: `"100"`

## Hướng dẫn triển khai

```bash
cd worker
npm install

# 1) Tạo database D1
npx wrangler d1 create hana-domain-sync-db
# Copy `database_id` vào wrangler.jsonc -> d1_databases[0].database_id

# 2) Chạy cả 3 migration (0001_init, 0002_seed_sources, 0003_free_tier_chunks)
npx wrangler d1 migrations apply hana-domain-sync-db --remote

# 3) Cấu hình secrets
npx wrangler secret put CF_ACCOUNT_ID
npx wrangler secret put CF_API_TOKEN
npx wrangler secret put ADMIN_TOKEN

# 3b) (Tùy chọn) Cảnh báo lỗi qua Telegram — lấy token từ @BotFather, chat id từ @userinfobot
npx wrangler secret put TELEGRAM_BOT_TOKEN
npx wrangler secret put TELEGRAM_CHAT_ID

# 4) Kiểm tra type & deploy
npm run typecheck
npm run deploy
```

> **Lịch chạy tự động (12 giờ/lần):** dùng **Cron Triggers** — cơ chế này **có trên Workers Free** (5 trigger/account, mỗi lần chạy 10 ms CPU, wall-time 15 phút), KHÁC với `schedules` nằm trong binding `workflows` (chỉ Workers Paid, thêm vào sẽ làm `wrangler deploy` báo `Trigger configuration ... only partially updated` và Workflow không có bản deploy).
>
> ```jsonc
> // wrangler.jsonc
> "triggers": { "crons": ["0 */12 * * *"] }   // 00:00 & 12:00 UTC = 07:00 & 19:00 giờ Việt Nam
> ```
>
> Handler `scheduled()` trong `src/index.ts` chỉ việc gọi `DOMAIN_SYNC_WORKFLOW.create()` rồi trả về — toàn bộ 40 phút đồng bộ chạy bên trong Workflow, xa rời giới hạn 10 ms CPU của cron. Nếu không khởi tạo được instance thì gửi cảnh báo Telegram. `concurrency: { limit: 1 }` vẫn giữ nguyên nên lần chạy kế tiếp tự xếp hàng thay vì chạy song song.
>
> Muốn đổi giờ thì sửa cron (UTC): `"0 1,13 * * *"` = 08:00 & 20:00 VN, `"30 2 * * *"` = 09:30 VN. Vẫn có thể kích hoạt thủ công bất cứ lúc nào bằng `POST /api/sync`.

## Kiểm thử local

```bash
cd worker
npm test
```

## HTTP API (bảo vệ bằng `Authorization: Bearer <ADMIN_TOKEN>`)

- `GET /health` — kiểm tra Worker hoạt động (public)
- `POST /api/sync` — kích hoạt chạy ngay (`{ "forcePolicySync": false, "forceRefreshSources": false }`)
- `GET /api/sync/:id` — xem trạng thái Workflow instance
- `POST /api/notify/test` — gửi tin nhắn thử tới Telegram chat đã cấu hình (dùng để kiểm tra sau khi đổi token)
- `GET /api/status` — chế độ (`free`/`paid`), `maxManagedLists`, thống kê D1, `sync_state`, `failed_changes`, lần chạy gần nhất
- `GET /api/sources` — xem danh sách nguồn URL (đồng bộ KV → D1 trước khi trả)
- `POST /api/sources` — thêm/cập nhật URL nguồn (`{ "url": "https://...", "enabled": true }`) — ghi vào KV
- `DELETE /api/sources/:id` — xóa nguồn URL (xóa khỏi KV + xóa state ở D1)
- `GET /api/domains?q=...&limit=100&offset=0` — tra cứu domain sạch (tự đọc `desired_buckets` trong Free mode)
- `GET /api/malformed?limit=100&offset=0` — xem `malformed_lines`
- `GET /api/runs?limit=20` — lịch sử các lần chạy

## Cảnh báo lỗi qua Telegram

Khi một lần đồng bộ **thất bại** (abort vì vượt giới hạn domain, hết `MAX_CHAIN_DEPTH`, spin detector, lỗi API Cloudflare, lỗi không mong muốn…), Worker gửi một tin nhắn tới Telegram:

```
🚨 Hana Domain Sync — RUN FAILED
run: <instance id>
phase: <phase> (chain <n>)
error: <lỗi>
sources: 3/14 changed
desired: 290043 domains, lists: 291
added: 648, removed: 940
at: 2026-12-25T15:42:00.000Z
```

- **Điểm đặt:** `src/workflow.ts` bọc cả hai runner (free lẫn paid), nên mọi đường lỗi đều đi qua một chỗ duy nhất.
- **Chỉ báo lỗi cuối cùng:** các instance chain trung gian trả `status: "success"` khi chuyển tiếp, nên không spam; chỉ instance kết thúc run mới gửi.
- **Không bao giờ phá run:** hàm gửi nuốt mọi lỗi mạng và trả `{ ok, error }`; gửi lỗi chỉ ghi `console.error`, không thay thế lỗi gốc.
- **Tốn 1 subrequest**, chỉ khi run thất bại (ngân sách mỗi instance còn dư dưới cap cứng 50 của Workers Free).
- **Không cấu hình = bỏ qua:** thiếu `TELEGRAM_BOT_TOKEN` hoặc `TELEGRAM_CHAT_ID` thì chỉ ghi log, không báo lỗi.

Kiểm tra bằng `POST /api/notify/test` (cần `Authorization: Bearer <ADMIN_TOKEN>`) — trả `{ "ok": true }` nếu Telegram nhận tin.

> Hai giá trị này là **secret**, không nằm trong `wrangler.jsonc`. Nếu token bị lộ, đổi token ở @BotFather rồi chạy lại `wrangler secret put`.

## Đồng bộ hai chiều (D1 ↔ Cloudflare)

Trước đây chiều Cloudflare → D1 **chỉ dừng ở mức ghi lại để hiển thị**: `applied_buckets` luôn được chốt bằng `desired_buckets` ở `finalize`, nên mọi thay đổi tay trên Dashboard bị ngó lơ — domain bị xóa tay thì mất vĩnh viễn, domain thêm tay thì nằm lại vĩnh viễn, list bị xóa tay thì ~1,000 domain ngừng bị chặn mà không báo lỗi.

Thêm phase **`reconcile_applied`** (migration `0004_mirror_deltas.sql`) để chiều ngược lại thực sự hoạt động:

```
sync_cf_lists_meta   phát hiện list lệch (count / updated_at) hoặc bị xóa → pruned
sync_cf_list_items   tải lại item, so với snapshot cũ → ghi delta vào mirror_deltas
reconcile_applied    gom delta vào applied_buckets → diff lại bucket đó → queue batch
apply_ops            áp batch (xóa trước, thêm sau) → CF khớp D1 trở lại
```

| Thay đổi tay trên Dashboard | Kết quả lần sync kế tiếp |
| --- | --- |
| **Xóa** domain khỏi list | domain được **append lại** |
| **Thêm** domain vào list | domain bị **remove** |
| **Xóa hẳn** 1 list | list được **tạo lại** + domain được bồi hoàn |
| **Làm rỗng** 1 list | được bồi hoàn → `clean_empty` thấy list có item nên **không** xóa oan |

Điểm cần biết:

- **Không đổi = không tốn gì.** Khi không có list nào lệch thì `reconcile_applied` chỉ chạy 1 câu `SELECT` rồi chuyển phase — không đụng `applied_buckets`, không sinh batch, không PATCH.
- **Chi phí tỉ lệ với thay đổi**, không với quy mô: mỗi list lệch chỉ ghi tối đa 64 dòng `mirror_deltas` (thường là 0–3 list), thay vì phải viết lại toàn bộ 64 dòng `applied_buckets`.
- **An toàn khi retry:** `mirror_deltas` dùng `ON CONFLICT … DO UPDATE` với snapshot tính lại, nên một step bị chạy lại không nhân đôi delta.
- **Không phát hiện được gì?** List phải đổi `count` hoặc `updated_at` thì mới bị tải lại — đó là điều kiện cần để biết có thay đổi. Sửa tay trong lúc một run đang chạy sẽ được bắt ở lần chạy kế tiếp.
- **Vẫn có guard:** nếu `desired_buckets` rỗng (D1 hỏng) thì run **abort** ở `build_buckets`, không bao giờ xóa sạch CF theo dữ liệu hỏng.

Đã có test phủ: `test/free-tier.test.ts` mô phỏng tay xóa 1 domain, tay thêm 1 domain, và tay xóa hẳn 1 list, rồi khẳng định cả ba đều được bồi hoàn và tổng vẫn đúng 3,000 domain / 300 list.

## Quản lý danh sách nguồn URL (lưu ở KV)

Danh sách nguồn **lưu trong Workers KV** cho dễ thêm/xóa; dữ liệu runtime của từng nguồn (`etag`, `content_hash`, `domain_count`, `last_status`, ...) vẫn nằm trong bảng `sources` của D1.

- **Khóa:** `sources:list` (binding `SOURCES_KV`, namespace id `0dc6e2e303b44e7a84a56fab475c24cf`)
- **Sửa trên Dashboard:** Cloudflare Dashboard → Workers & Pages → `hana-domain-sync-worker` → Settings → Bindings → `SOURCES_KV` → Open editor → sửa mảng `sources` → Save
- **Sửa bằng CLI:**

```bash
npx wrangler kv key get    "sources:list" --binding SOURCES_KV --remote
npx wrangler kv key put    "sources:list" --binding SOURCES_KV --path ./sources.json --remote
```

- **Sửa bằng API:** `POST /api/sources` / `DELETE /api/sources/:id` (ghi vào KV rồi đồng bộ sang D1)

### Đồng bộ KV → D1

Chạy ở đầu mỗi lần sync (phase `init`) và ở các endpoint `/api/sources`, `/api/status`:

| Đổi ở KV | Hậu quả |
| --- | --- |
| Thêm URL | Tạo row `sources` mới → tải ở lần sync kế tiếp |
| Xóa URL | Xóa row `sources` + toàn bộ state (`source_domains`, `source_bucket_chunks`, ...) → domain bị gỡ khỏi Gateway list ở lần sync kế tiếp |
| Đổi `enabled` | Cập nhật `enabled` tương ứng |
| JSON hỏng | Báo lỗi rõ ràng, **không** âm thầm sync rỗng |

### Định dạng

```json
{
  "version": 1,
  "sources": [
    { "url": "https://example.com/hosts.txt", "enabled": 1 },
    "https://other.example/hosts.txt"
  ]
}
```

> Mảng string (`"https://..."`) cũng được chấp nhận và mặc định `enabled = 1`; URL trùng lặp sẽ tự khử.

### Lưu ý

- Lần đọc đầu tiên **bootstrap** KV từ D1, nên nâng cấp từ bản cũ không mất danh sách 14 nguồn sẵn có.
- KV free: 1,000 writes/ngày. Khi danh sách không đổi thì reconcile **không ghi gì** → không tốn quota (đã có test phủ).
- KV là eventually consistent — thay đổi có thể mất tới ~60s mới lan ra toàn cầu (thường nhanh hơn nhiều).
- Sau khi sửa KV, domain chỉ được đẩy vào Gateway list ở **lần `POST /api/sync` kế tiếp**.
- `migrations/0002_seed_sources.sql` + `test/fixtures/listurl.txt` vẫn là seed cho cài đặt mới (test ép 2 file phải giống nhau); KV được bootstrap từ chúng sau lần migrate đầu tiên.
