# Facebook Apify Backup API

BE trung gian cho UI `crawl_fb`.

FE chỉ cần gọi API này. Nếu cấu hình `PRIMARY_FACEBOOK_API_BASE_URL`, API sẽ thử BE chính trước. Nếu BE chính lỗi hoặc trả dữ liệu crawl rỗng, API tự chạy Apify Actor làm backup. Nếu không cấu hình BE chính, API chạy Apify trực tiếp.

## Chạy local

```powershell
cd E:\Tich_hop\scraper-linkedin\facebook_apify_backup_api
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
python -m uvicorn app.main:app --host 0.0.0.0 --port 8002 --reload
```

## Cấu hình `.env`

```env
APIFY_TOKEN=
APIFY_ACTOR_ID=decent_nestling/fb-group-crawler-python
APIFY_MAX_ROUNDS=15
APIFY_TIMEOUT_SEC=300

# Để trống nếu muốn chạy Apify trực tiếp.
PRIMARY_FACEBOOK_API_BASE_URL=
PRIMARY_FACEBOOK_TIMEOUT_SEC=120
FALLBACK_ON_EMPTY=true

N8N_DEFAULT_EMAIL=
N8N_WEBHOOK_GET_GROUPS=
N8N_WEBHOOK_GET_POSTS_BY_EMAIL=
N8N_WEBHOOK_ADD_GROUPS_BULK=
N8N_TIMEOUT_SEC=60

CORS_ORIGINS=http://localhost:3000,http://127.0.0.1:3000
```

Các endpoint quản lý dữ liệu đọc Google Sheets thông qua n8n:

- `GET /api/v1/groups` -> `N8N_WEBHOOK_GET_GROUPS`
- `GET /api/v1/Posts` -> `N8N_WEBHOOK_GET_POSTS_BY_EMAIL`
- `POST /api/v1/groups/bulk-add` -> `N8N_WEBHOOK_ADD_GROUPS_BULK`

Workflow n8n hiện filter theo email, nên cần set `N8N_DEFAULT_EMAIL` đúng email trong sheet.

## Cấu hình frontend

Trong `linkedin-crawler-ui/.env.local`:

```env
NEXT_PUBLIC_API_FACEBOOK_BASE_URL=http://127.0.0.1:8002
NEXT_PUBLIC_API_BASE_URL=http://127.0.0.1:8002
```

Sau đó restart frontend. Giao diện Facebook vẫn bấm crawl như cũ, người dùng không cần chọn phương thức chạy.
