from __future__ import annotations

import os
import logging
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

load_dotenv()

logger = logging.getLogger(__name__)


class GroupInput(BaseModel):
    name: str = ""
    url: str
    Intent: str | None = None


class FacebookAccount(BaseModel):
    useName: str | None = None
    password: str | None = None


class CrawlPayload(BaseModel):
    groups: list[GroupInput] = Field(default_factory=list)
    tkFB: FacebookAccount | None = None


class LoginPayload(BaseModel):
    email: str | None = None
    password: str | None = None


class BulkGroupsPayload(BaseModel):
    groups: list[dict[str, Any]] = Field(default_factory=list)


def _csv_env(name: str, default: str) -> list[str]:
    raw = os.getenv(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _primary_base_url() -> str:
    return os.getenv("PRIMARY_FACEBOOK_API_BASE_URL", "").strip().rstrip("/")


def _default_sheet_email(email: str | None = None) -> str:
    return _first_non_empty(email, os.getenv("N8N_DEFAULT_EMAIL"))


def _webhook_url(name: str) -> str:
    return os.getenv(name, "").strip()


def _actor_id_for_url(actor_id: str) -> str:
    return actor_id.strip().replace("/", "~")


def _first_non_empty(*values: Any) -> str:
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def _safe_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _valid_post_url(value: Any) -> str:
    url = _first_non_empty(value)
    if not url:
        return ""
    post_markers = ("/posts/", "/permalink/", "story_fbid=", "multi_permalinks=")
    if "facebook.com" in url and any(marker in url for marker in post_markers):
        return url
    return ""


def _map_post(post: dict[str, Any]) -> dict[str, Any]:
    url = _valid_post_url(post.get("url")) or _valid_post_url(post.get("timestamp_href"))
    return {
        "author": _first_non_empty(post.get("author"), "Unknown"),
        "content": _first_non_empty(post.get("content")),
        "reactions": _safe_int(post.get("reactions")),
        "comments": _safe_int(post.get("comments")),
        "shares": _safe_int(post.get("shares")),
        "score": _safe_int(post.get("score")),
        "url": url,
        "date": _first_non_empty(post.get("date"), post.get("timestamp")),
        "timestamp": _first_non_empty(post.get("timestamp"), post.get("date")),
        "timestamp_href": _first_non_empty(post.get("timestamp_href"), url),
        "media_url": post.get("media_url"),
        "images": post.get("images") if isinstance(post.get("images"), list) else [],
    }


def _normalize_match_text(value: Any) -> str:
    return " ".join(_first_non_empty(value).lower().split()).lstrip("·•-–—|: ")


def _fill_hot_post_url_from_posts(hot_post: dict[str, Any], posts: list[dict[str, Any]]) -> dict[str, Any]:
    if hot_post.get("url"):
        return hot_post

    hot_content = _normalize_match_text(hot_post.get("content"))
    hot_score = _safe_int(hot_post.get("score"))
    hot_comments = _safe_int(hot_post.get("comments"))

    for post in posts:
        post_url = _valid_post_url(post.get("url")) or _valid_post_url(post.get("timestamp_href"))
        if not post_url:
            continue

        post_content = _normalize_match_text(post.get("content"))
        content_match = (
            hot_content
            and post_content
            and (
                hot_content in post_content
                or post_content in hot_content
                or hot_content[:80] in post_content
                or post_content[:80] in hot_content
            )
        )
        score_match = hot_score and hot_score == _safe_int(post.get("score"))
        comments_match = hot_comments and hot_comments == _safe_int(post.get("comments"))

        if content_match or (score_match and comments_match):
            hot_post["url"] = post_url
            hot_post["timestamp_href"] = _first_non_empty(hot_post.get("timestamp_href"), post_url)
            return hot_post

    return hot_post


def _map_apify_item(item: dict[str, Any], fallback_group: GroupInput) -> dict[str, Any]:
    hot_post = item.get("hot_post") if isinstance(item.get("hot_post"), dict) else {}
    posts = item.get("posts") if isinstance(item.get("posts"), list) else []
    mapped_hot_post = _map_post(hot_post)
    mapped_posts = [_map_post(post) for post in posts if isinstance(post, dict)]
    mapped_hot_post = _fill_hot_post_url_from_posts(mapped_hot_post, mapped_posts)
    group_name = _first_non_empty(
        item.get("group_name"),
        item.get("group_title"),
        fallback_group.name,
        fallback_group.url,
    )
    group_url = _first_non_empty(item.get("group_url"), fallback_group.url)
    return {
        "group_name": group_name,
        "group_title": _first_non_empty(item.get("group_title"), group_name),
        "group_url": group_url,
        "member_count": _first_non_empty(item.get("member_count")),
        "posts_fetched": _safe_int(item.get("posts_fetched") or len(posts)),
        "posts_with_time_count": _safe_int(item.get("posts_with_time_count")),
        "total_posts_24h": _safe_int(item.get("posts_fetched") or len(posts)),
        "hot_post": mapped_hot_post,
        "posts": mapped_posts,
        "status": _first_non_empty(item.get("status"), "APIFY_BACKUP_OK"),
        "intent": fallback_group.Intent,
    }


async def _run_apify_for_group(group: GroupInput) -> list[dict[str, Any]]:
    token = os.getenv("APIFY_TOKEN", "").strip()
    actor_id = os.getenv("APIFY_ACTOR_ID", "").strip()
    if not token:
        raise RuntimeError("APIFY_TOKEN chưa được cấu hình.")
    if not actor_id:
        raise RuntimeError("APIFY_ACTOR_ID chưa được cấu hình.")

    max_rounds = int(os.getenv("APIFY_MAX_ROUNDS", "15"))
    timeout_sec = float(os.getenv("APIFY_TIMEOUT_SEC", "300"))
    actor_path = _actor_id_for_url(actor_id)
    url = f"https://api.apify.com/v2/acts/{actor_path}/run-sync-get-dataset-items"
    actor_input = {
        "groupName": group.name or group.url,
        "groupUrl": group.url,
        "maxRounds": max_rounds,
    }

    async with httpx.AsyncClient(timeout=timeout_sec) as client:
        response = await client.post(url, params={"token": token}, json=actor_input)
        response.raise_for_status()
        data = response.json()

    if isinstance(data, list):
        return [_map_apify_item(item, group) for item in data if isinstance(item, dict)]
    if isinstance(data, dict):
        return [_map_apify_item(data, group)]
    return []


async def run_backup_crawl(payload: CrawlPayload) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for group in payload.groups:
        results.extend(await _run_apify_for_group(group))
    return results


def _payload_dict(payload: BaseModel) -> dict[str, Any]:
    if hasattr(payload, "model_dump"):
        return payload.model_dump()
    return payload.dict()


def _crawl_payload_from_json(payload_json: dict[str, Any]) -> CrawlPayload:
    if hasattr(CrawlPayload, "model_validate"):
        return CrawlPayload.model_validate(payload_json)
    return CrawlPayload.parse_obj(payload_json)


def _response_has_crawl_data(payload: dict[str, Any]) -> bool:
    data = payload.get("data")
    if not isinstance(data, list) or not data:
        return False

    for item in data:
        if not isinstance(item, dict):
            continue
        posts = item.get("posts")
        hot_post = item.get("hot_post")
        if isinstance(posts, list) and posts:
            return True
        if isinstance(hot_post, dict) and hot_post:
            return True
        if _safe_int(item.get("posts_fetched") or item.get("total_posts_24h")) > 0:
            return True
    return False


async def _post_to_primary(
    path: str,
    body: dict[str, Any],
    timeout_sec: float | None = None,
) -> dict[str, Any]:
    base_url = _primary_base_url()
    if not base_url:
        raise RuntimeError("PRIMARY_FACEBOOK_API_BASE_URL is not configured.")

    timeout = timeout_sec or float(os.getenv("PRIMARY_FACEBOOK_TIMEOUT_SEC", "120"))
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(f"{base_url}{path}", json=body)
        response.raise_for_status()
        data = response.json()

    if not isinstance(data, dict):
        raise RuntimeError("Primary API returned a non-object JSON response.")
    return data


async def _get_from_primary(path: str) -> dict[str, Any] | None:
    base_url = _primary_base_url()
    if not base_url:
        return None

    timeout = float(os.getenv("PRIMARY_FACEBOOK_TIMEOUT_SEC", "120"))
    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.get(f"{base_url}{path}")
        response.raise_for_status()
        data = response.json()

    return data if isinstance(data, dict) else None


async def _post_to_n8n(env_name: str, body: dict[str, Any]) -> dict[str, Any] | None:
    url = _webhook_url(env_name)
    if not url:
        return None

    timeout = float(os.getenv("N8N_TIMEOUT_SEC", "60"))
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(url, json=body)
            response.raise_for_status()
            data = response.json()
    except httpx.HTTPStatusError as exc:
        logger.warning(
            "n8n webhook %s returned HTTP %s for %s",
            env_name,
            exc.response.status_code,
            url,
        )
        return None
    except httpx.HTTPError as exc:
        logger.warning("Could not call n8n webhook %s: %s", env_name, exc)
        return None
    except ValueError as exc:
        logger.warning("n8n webhook %s returned invalid JSON: %s", env_name, exc)
        return None

    return data if isinstance(data, dict) else None


def _extract_response_data(payload: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    data = payload.get("data")
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    return []


def _parse_member_count(value: Any) -> int | None:
    text = _first_non_empty(value)
    if not text:
        return None
    normalized = text.lower().replace(",", ".")
    import re

    match = re.search(r"([\d.]+)\s*([kmb]?)", normalized)
    if not match:
        return None
    number = float(match.group(1))
    suffix = match.group(2)
    multiplier = {"": 1, "k": 1_000, "m": 1_000_000, "b": 1_000_000_000}.get(suffix, 1)
    return int(number * multiplier)


def _map_sheet_group(row: dict[str, Any]) -> dict[str, Any]:
    group_name = _first_non_empty(row.get("group_name"), row.get("Tên nhóm"), row.get("name_group"))
    url = _first_non_empty(row.get("url"), row.get("URL_Nhóm"), row.get("url_group"), row.get("link_group"))
    members_raw = _first_non_empty(row.get("members"), row.get("Thành viên"), row.get("member"))
    intent = _first_non_empty(row.get("intent"), row.get("type"), row.get("Intent"), "general")
    return {
        "group_name": group_name,
        "url": url,
        "intent": intent,
        "members": _parse_member_count(members_raw),
        "last_crawl": _first_non_empty(row.get("last_crawl"), row.get("Crawl gần nhất"), row.get("Ngày")),
        "date_crawl": _first_non_empty(row.get("date_crawl"), row.get("Ngày")),
        "posts_per_week": _safe_int(row.get("posts_per_week") or row.get("Post/tuần")),
        "health_score": _safe_int(row.get("health_score")),
        "chay_24h": bool(row.get("chay_24h")) if row.get("chay_24h") is not None else None,
        "status": _first_non_empty(row.get("status"), "ACTIVE"),
    }


def _map_sheet_post(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "group_name": _first_non_empty(row.get("group_name"), row.get("Tên nhóm")),
        "total_posts_24h": _safe_int(
            row.get("total_posts_24h") or row.get("Tổng số bài lấy được mỗi lần cào")
        ),
        "link_group": _first_non_empty(row.get("link_group"), row.get("URL_Nhóm"), row.get("group_url")),
        "url": _valid_post_url(row.get("url")) or _valid_post_url(row.get("URL_Bài_Viết")),
        "date": _first_non_empty(row.get("date"), row.get("Đăng vào"), row.get("Ngày")),
        "dateCrawl": _first_non_empty(row.get("dateCrawl"), row.get("Ngày")),
        "intent": _first_non_empty(row.get("intent"), row.get("type")),
        "reactions": _safe_int(row.get("reactions") or row.get("Số like")),
        "comments": _safe_int(row.get("comments") or row.get("Số comment")),
        "shares": _safe_int(row.get("shares") or row.get("Số lượng báo cáo")),
        "score": _safe_int(row.get("score") or row.get("Điểm")),
        "content": _first_non_empty(row.get("content"), row.get("Nội dung")),
        "media_url": row.get("media_url"),
        "images": row.get("images") if isinstance(row.get("images"), list) else [],
    }


def _map_group_for_n8n(group: dict[str, Any], email: str) -> dict[str, Any]:
    return {
        "email": email,
        "url_group": _first_non_empty(group.get("url_group"), group.get("link_group"), group.get("url")),
        "name_group": _first_non_empty(group.get("name_group"), group.get("group_name"), group.get("name")),
        "member": group.get("member") or group.get("members") or "",
        "memberCount": group.get("memberCount") or group.get("members") or "",
        "type": _first_non_empty(group.get("type"), group.get("intent"), "general"),
    }


async def crawl_with_fallback(payload: CrawlPayload) -> dict[str, Any]:
    fallback_on_empty = _bool_env("FALLBACK_ON_EMPTY", default=True)
    primary_error: str | None = None

    if _primary_base_url():
        try:
            primary_payload = await _post_to_primary(
                "/api/v1/CrawlFbForFE",
                _payload_dict(payload),
            )
            if not fallback_on_empty or _response_has_crawl_data(primary_payload):
                primary_payload.setdefault("source", "primary")
                primary_payload.setdefault("fallback_used", False)
                return primary_payload
            primary_error = "Primary API completed but returned no crawl data."
        except Exception as exc:
            primary_error = str(exc)

    data = await run_backup_crawl(payload)
    return {
        "status": "success",
        "message": "Crawl bằng Apify backup thành công.",
        "source": "apify_backup",
        "fallback_used": bool(primary_error),
        "primary_error": primary_error,
        "data": data,
    }


app = FastAPI(title="Facebook Apify Backup API", version="0.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=_csv_env(
        "CORS_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000",
    ),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "success": True,
        "message": "Facebook backup API is healthy",
        "primary_configured": bool(_primary_base_url()),
        "apify_configured": bool(os.getenv("APIFY_TOKEN", "").strip()),
    }


@app.post("/api/v1/CrawlFbForFE")
async def crawl_for_fe(payload: CrawlPayload) -> dict[str, Any]:
    return await crawl_with_fallback(payload)


@app.websocket("/api/v1/ws/CrawlFbForFE/{email}")
async def crawl_for_fe_ws(websocket: WebSocket, email: str) -> None:
    await websocket.accept()
    try:
        payload_json = await websocket.receive_json()
        payload = _crawl_payload_from_json(payload_json)
        await websocket.send_json(
            {
                "status": "processing",
                "message": "Đang chạy crawler, sẽ tự fallback sang Apify nếu cần...",
            },
        )
        result = await crawl_with_fallback(payload)
        result.setdefault("status", "success")
        result.setdefault("message", "Crawl hoàn tất.")
        result["email"] = email
        await websocket.send_json(result)
    except WebSocketDisconnect:
        return
    except Exception as exc:
        logger.exception("Facebook crawl WebSocket failed.")
        await websocket.send_json(
            {
                "status": "error",
                "message": str(exc) or repr(exc),
            },
        )
    finally:
        await websocket.close()


@app.post("/api/v1/auth/login")
async def login(payload: LoginPayload) -> dict[str, Any]:
    if _primary_base_url():
        try:
            return await _post_to_primary("/api/v1/auth/login", _payload_dict(payload))
        except Exception:
            pass
    return {
        "status": "success",
        "message": "Backup mode: bỏ qua login Facebook.",
        "session_id": payload.email or "backup-session",
    }


@app.post("/api/v1/auth/check-phone-approval")
async def check_phone_approval(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    if _primary_base_url():
        try:
            return await _post_to_primary("/api/v1/auth/check-phone-approval", payload or {})
        except Exception:
            pass
    return {"status": "success", "message": "Backup mode: approved."}


@app.post("/api/v1/auth/submit-otp")
async def submit_otp(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    if _primary_base_url():
        try:
            return await _post_to_primary("/api/v1/auth/submit-otp", payload or {})
        except Exception:
            pass
    return {"status": "success", "message": "Backup mode: OTP accepted."}


@app.get("/api/v1/intents")
async def get_intents() -> dict[str, Any]:
    if _primary_base_url():
        try:
            data = await _get_from_primary("/api/v1/intents")
            if data is not None:
                return data
        except Exception:
            pass
    return {
        "status": "success",
        "message": "Get intents successfully",
        "data": [
            {"name": "Tổng hợp", "value": "general"},
            {"name": "Tuyển dụng", "value": "recruitment"},
            {"name": "Bán hàng", "value": "sales"},
        ],
    }


@app.get("/api/v1/groups")
async def get_groups(email: str | None = Query(default=None)) -> dict[str, Any]:
    if _primary_base_url():
        try:
            data = await _get_from_primary("/api/v1/groups")
            if data is not None:
                return data
        except Exception:
            pass
    sheet_email = _default_sheet_email(email)
    if sheet_email:
        data = await _post_to_n8n("N8N_WEBHOOK_GET_GROUPS", {"email": sheet_email})
        rows = _extract_response_data(data)
        return {
            "status": "success",
            "message": "Get groups from Google Sheets successfully",
            "data": [_map_sheet_group(row) for row in rows],
        }

    return {
        "status": "success",
        "message": "N8N_DEFAULT_EMAIL hoặc email query chưa được cấu hình.",
        "data": [],
    }


@app.post("/api/v1/groups/bulk-add")
async def bulk_add_groups(payload: BulkGroupsPayload, email: str | None = Query(default=None)) -> dict[str, Any]:
    if _primary_base_url():
        try:
            return await _post_to_primary("/api/v1/groups/bulk-add", _payload_dict(payload))
        except Exception:
            pass

    sheet_email = _default_sheet_email(email)
    if not sheet_email:
        return {
            "success": "error",
            "message": "N8N_DEFAULT_EMAIL hoặc email query chưa được cấu hình.",
        }

    groups = [_map_group_for_n8n(group, sheet_email) for group in payload.groups]
    response = await _post_to_n8n("N8N_WEBHOOK_ADD_GROUPS_BULK", {"groups": groups})
    if response is not None:
        return {
            "success": "success",
            "message": response.get("message", "Add groups successfully"),
            "data": response,
        }

    return {"success": "error", "message": "N8N_WEBHOOK_ADD_GROUPS_BULK chưa được cấu hình."}


@app.get("/api/v1/Posts")
async def get_posts(email: str | None = Query(default=None)) -> dict[str, Any]:
    if _primary_base_url():
        try:
            data = await _get_from_primary("/api/v1/Posts")
            if data is not None:
                return data
        except Exception:
            pass

    sheet_email = _default_sheet_email(email)
    if sheet_email:
        data = await _post_to_n8n("N8N_WEBHOOK_GET_POSTS_BY_EMAIL", {"email": sheet_email})
        rows = _extract_response_data(data)
        return {
            "status": "success",
            "message": "Get posts from Google Sheets successfully",
            "data": [_map_sheet_post(row) for row in rows],
        }
    return {"status": "success", "message": "Backup chưa lưu lịch sử posts.", "data": []}


@app.get("/api/v1/user-scores")
async def get_user_scores() -> dict[str, Any]:
    if _primary_base_url():
        try:
            data = await _get_from_primary("/api/v1/user-scores")
            if data is not None:
                return data
        except Exception:
            pass
    return {"status": "success", "message": "Backup chưa có user scores.", "data": []}


@app.post("/api/v1/posts/interact")
async def interact_post(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    if _primary_base_url():
        try:
            return await _post_to_primary("/api/v1/posts/interact", payload or {})
        except Exception:
            pass
    return {"success": "success", "message": "Backup mode: interaction skipped."}
