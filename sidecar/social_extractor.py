#!/usr/bin/env python3
"""Lightweight HTTP sidecar for social media extraction and bounded media fetch."""
from __future__ import annotations

import concurrent.futures
import gzip
import hashlib
import html
import http.server
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from datetime import datetime
from html.parser import HTMLParser
from typing import Any

try:
    import yt_dlp  # type: ignore
except ImportError:
    yt_dlp = None

BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
MOBILE_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1"
BOT_UA = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
DEFAULT_MAX_MEDIA_BYTES = 20 << 20
LOOPBACK = {"127.0.0.1", "localhost", "::1"}

WBI_MIXIN_TAB = (
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35,
    27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13,
    37, 48, 7, 16, 24, 55, 40, 61, 26, 17, 0, 1, 60, 51, 30, 4,
    22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11, 36, 20, 34, 44, 52,
)
SHORTENERS = {"b23.tv", "bili2233.cn", "v.douyin.com", "xhslink.com", "xhslink.cn", "v.kuaishou.com"}
LOW_REPLIES = {"第一", "沙发", "前排", "热乎", "热乎的", "打卡", "来了", "围观", "好耶", "666", "草", "哈哈", "哈哈哈"}
BLOCKED_TITLES = ("登录", "验证码", "安全验证", "访问受限", "just a moment", "attention required", "access denied", "page not found", "404")
PLATFORM_HOSTS = (
    ("bilibili", ("b23.tv", "bili2233.cn", "bilibili.com")),
    ("douyin", ("douyin.com", "iesdouyin.com")),
    ("xiaohongshu", ("xhslink.com", "xhslink.cn", "xiaohongshu.com")),
    ("weibo", ("weibo.com", "weibo.cn")),
    ("kuaishou", ("kuaishou.com", "chenzhongtech.com")),
    ("netease", ("music.163.com",)),
    ("twitter", ("x.com", "twitter.com", "fxtwitter.com", "vxtwitter.com", "fixupx.com")),
)

RE_BVID = re.compile(r"BV[0-9A-Za-z]{10}")
RE_AVID = re.compile(r"(?i)(?:^|/)av(\d+)(?:$|[/?#])")
RE_OPUS = re.compile(r"/(?:opus/)?(\d{15,})")
RE_ARTICLE = re.compile(r"(?i)/read/cv(\d+)")
RE_BANGUMI = re.compile(r"(?i)/bangumi/play/(ep|ss)(\d+)")
RE_LIVE = re.compile(r"^/(?:blanc/|h5/)?(\d+)(?:/|$)")
RE_HMS = re.compile(r"(?i)^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?$")
RE_TS_LINE = re.compile(r"\[(\d{1,2}):(\d{2})(?::(\d{2}))?\]")
RE_EMOTE = re.compile(r"\[[^\[\]]{1,12}\]")
RE_DOUYIN_ID = re.compile(r"/(?:video|note|slides|share/video|share/note)/(\d{10,25})")
RE_DOUYIN_META = re.compile(r"-\s*([^-]+?)于(\d{8})发布在抖音(?:，已经收获了([^个，。]+?)个喜欢)?")
RE_XHS_ID = re.compile(r"/(?:explore|discovery/item|user/profile/[^/]+)/([0-9a-zA-Z]{16,32})")
RE_XHS_TOPIC = re.compile(r"\[话题\]#?")
RE_WEIBO_STATUS = re.compile(r"^/(?:\d+/)?(?:detail|status|statuses)/([0-9A-Za-z]+)")
RE_WEIBO_BID = re.compile(r"^/\d+/([0-9A-Za-z]{6,20})(?:/|$)")
RE_KS_ID = re.compile(r"/(?:short-video|photo|fw/photo)/([0-9A-Za-z_-]+)")
RE_NETEASE_SONG = re.compile(r"/song/(\d+)")
RE_TWEET = re.compile(r"^/([^/]+)/status/(\d+)")
RE_JS_UNDEF = re.compile(r'"(?:\\.|[^"\\])*"|(?<![\w$])undefined(?![\w$])')
RE_BR = re.compile(r"(?i)<br\s*/?>")
RE_TAGS = re.compile(r"<[^>]+>")


class UnsupportedError(Exception):
    pass


class UpstreamError(Exception):
    pass


class MediaTooLargeError(Exception):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _HTMLParser(HTMLParser):
    SKIP = {"script", "style", "noscript", "svg", "nav", "footer"}

    def __init__(self, ids: set[str], classes: set[str]):
        super().__init__(convert_charrefs=True)
        self.meta: dict[str, str] = {}
        self.title: list[str] = []
        self.target: list[str] = []
        self._in_title, self._skip, self._hit = False, 0, 0
        self._ids, self._cls = ids, classes

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t = tag.lower()
        amap = {k.lower(): (v or "") for k, v in attrs}
        if t == "meta":
            k = (amap.get("property") or amap.get("name") or "").strip().lower()
            v = amap.get("content", "").strip()
            if k and v and k not in self.meta:
                self.meta[k] = v
            return
        if t == "title":
            self._in_title = True
        if t in self.SKIP:
            self._skip += 1
        elif self._hit:
            self._hit += 1
        elif amap.get("id", "") in self._ids or (set(amap.get("class", "").split()) & self._cls):
            self._hit = 1

    def handle_endtag(self, tag: str) -> None:
        t = tag.lower()
        if t == "title":
            self._in_title = False
        if t in self.SKIP and self._skip:
            self._skip -= 1
        elif self._hit:
            self._hit -= 1

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title.append(data)
        if self._hit and not self._skip:
            self.target.append(data)


def parse_html(html_str: str, ids: set[str] | None = None, classes: set[str] | None = None) -> tuple[dict[str, str], str, str]:
    p = _HTMLParser(ids or set(), classes or set())
    p.feed(html_str)
    return p.meta, collapse("".join(p.title)), collapse(" ".join(p.target))


def dig(obj: Any, *keys: str, default: Any = None) -> Any:
    cur = obj
    for k in keys:
        if not isinstance(cur, dict):
            return default
        cur = cur.get(k)
        if cur is None:
            return default
    return cur


def collapse(s: str) -> str:
    return " ".join((s or "").replace("图片加载中", " ").split())


def clip(s: str, n: int) -> str:
    s = (s or "").strip()
    return s if len(s) <= n else s[: max(0, n - 1)].rstrip() + "…"


def first(*vals: Any) -> str:
    return next((v.strip() for v in vals if isinstance(v, str) and v.strip()), "")


def strip_html(raw: str) -> str:
    return html.unescape(RE_TAGS.sub("", RE_BR.sub("\n", raw))).strip() if raw and raw.strip() else ""


def fmt_dur(sec: int) -> str:
    h, rem = divmod(max(0, int(sec or 0)), 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def fmt_num(n: int, cn: bool = True) -> str:
    n = int(n or 0)
    if cn:
        return f"{n / 1e8:.1f}亿" if n >= 1e8 else (f"{n / 1e4:.1f}万" if n >= 1e4 else str(n))
    return f"{n / 1e6:.1f}M" if n >= 1e6 else (f"{n / 1e3:.1f}k" if n >= 1e3 else str(n))


def fmt_stats(counts: list[tuple[Any, str]], *prefix: str, cn: bool = True) -> str:
    segs = [p for p in prefix if p]
    for val, suf in counts:
        if isinstance(val, (int, float)) and val > 0:
            segs.append(f"{fmt_num(int(val), cn)}{suf}")
        elif isinstance(val, str) and (s := val.strip()) and s != "0":
            segs.append((fmt_num(int(s), cn) if s.isdigit() else s) + suf)
    return " · ".join(segs)


def ts_date(ts: Any) -> str:
    n = int(ts or 0)
    return datetime.fromtimestamp(n // 1000 if n > 1e12 else n).strftime("%Y-%m-%d") if n > 0 else ""


def norm_https(raw: str, bili_only: bool = False) -> str:
    s = (raw or "").strip()
    if s.startswith("//"):
        return "https:" + s
    if s.startswith("http://"):
        host = (urllib.parse.urlparse(s).hostname or "").lower()
        if host not in LOOPBACK and (not bili_only or host.endswith((".hdslb.com", ".bilibili.com"))):
            return "https://" + s[7:]
    return s


def img_obj(url: str, hdrs: dict[str, str] | None = None, w: Any = 0, h: Any = 0) -> dict[str, Any]:
    return {"url": url, "width": int(w or 0), "height": int(h or 0), "headers": dict(hdrs or {})}


def vid_obj(url: str, hdrs: dict[str, str] | None = None, dur: Any = 0, w: Any = 0, h: Any = 0) -> dict[str, Any]:
    return {"url": url, "duration_sec": int(dur or 0), "width": int(w or 0), "height": int(h or 0), "headers": dict(hdrs or {})}


def replace_js_undefined(s: str) -> str:
    return RE_JS_UNDEF.sub(lambda m: m.group(0) if m.group(0)[0] == '"' else "null", s) if "undefined" in s else s


def extract_js_json(html_str: str, marker: str) -> dict[str, Any] | None:
    idx = html_str.find(marker)
    if idx < 0:
        return None
    eq = html_str.find("=", idx + len(marker), idx + len(marker) + 36)
    start = html_str.find("{", eq + 1, eq + 68) if eq >= 0 else -1
    if start < 0:
        return None
    end = html_str.find("</script", start)
    seg = replace_js_undefined(html_str[start:] if end < 0 else html_str[start:end])
    try:
        obj, _ = json.JSONDecoder().raw_decode(seg)
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def pick_img(urls: list[str]) -> str:
    best = ""
    for raw in urls or []:
        u = norm_https(raw)
        if u and ".heic" not in u.lower() and any(e in u.lower() for e in (".jpg", ".jpeg", ".png", ".webp")):
            return u
        best = best or u
    return best


def derive_wbi_mixin_key(img_key: str, sub_key: str) -> str:
    orig = img_key + sub_key
    return "".join(orig[i] for i in WBI_MIXIN_TAB[:32] if i < len(orig))


def extract_wbi_stem(raw_url: str) -> str:
    p = urllib.parse.urlparse((raw_url or "").strip()).path or raw_url
    return p.rsplit("/", 1)[-1].rsplit(".", 1)[0].strip()


def sign_wbi_params(params: dict[str, Any], mixin_key: str, now_ts: int | None = None) -> str:
    if not mixin_key:
        return urllib.parse.urlencode(params)
    cleaned = {k: re.sub(r"[!'()*]", "", str(v)) for k, v in params.items() if v is not None}
    cleaned["wts"] = str(int(time.time() if now_ts is None else now_ts))
    enc = lambda x: urllib.parse.quote(x, safe="-_.~")
    q = "&".join(f"{enc(k)}={enc(cleaned[k])}" for k in sorted(cleaned))
    return f"{q}&w_rid={hashlib.md5((q + mixin_key).encode()).hexdigest()}"


def merge_bili_cookie(user_ck: str, guest_ck: str) -> str:
    uc, gc = (user_ck or "").strip(), (guest_ck or "").strip()
    if not uc or not gc or "buvid3=" in uc.lower():
        return uc or gc
    return f"{uc.rstrip('; ')}; {gc}"


def make_result(platform: str, url: str, **kw: Any) -> dict[str, Any]:
    res: dict[str, Any] = {
        "platform": platform, "url": url, "canonical_url": url, "title": "", "author": "",
        "summary": "", "raw_text": "", "stats": "", "published_at": "", "duration_sec": 0,
        "cover_url": "", "cover_headers": {}, "images": [], "video": None,
        "bvid": "", "cid": 0, "has_subtitles": False, "repost_author": "", "repost_text": "",
    }
    for k, v in kw.items():
        if k in res and v is not None:
            res[k] = v
    res["canonical_url"] = res["canonical_url"] or url
    res["duration_sec"] = int(res["duration_sec"] or 0)
    res["cid"] = int(res["cid"] or 0)
    res["has_subtitles"] = bool(res["has_subtitles"])
    return res


def detect_platform(raw_url: str) -> str:
    h = (urllib.parse.urlparse(raw_url).hostname or "").lower()
    for plat, domains in PLATFORM_HOSTS:
        if any(h == d or h.endswith("." + d) for d in domains):
            return plat
    return ""


def _build_opener(url: str, proxy_url: str, follow: bool = True) -> urllib.request.OpenerDirector:
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url and host not in LOOPBACK else {}
    handlers: list[Any] = [urllib.request.ProxyHandler(proxies)] + ([] if follow else [_NoRedirect()])
    return urllib.request.build_opener(*handlers)


def http_fetch(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: float = 12.0,
    max_bytes: int = 4 << 20,
    proxy_url: str = "",
    binary: bool = False,
) -> tuple[bytes, dict[str, str], int]:
    hdrs = {"User-Agent": BROWSER_UA, "Accept-Language": "zh-CN,zh;q=0.9"}
    if not binary:
        hdrs["Accept-Encoding"] = "gzip, deflate"
    if headers:
        lower_map = {k.lower(): k for k in hdrs}
        for k, v in headers.items():
            if v is None:
                continue
            if (old := lower_map.pop(k.lower(), None)) is not None:
                hdrs.pop(old, None)
            hdrs[k] = v
            lower_map[k.lower()] = k
    req = urllib.request.Request(url, headers=hdrs, method="GET")
    try:
        with _build_opener(url, proxy_url).open(req, timeout=timeout) as resp:
            rh = {k.lower(): v for k, v in resp.headers.items()}
            if (cl := rh.get("content-length", "").strip()).isdigit() and int(cl) > max_bytes:
                raise MediaTooLargeError("media exceeds max_bytes")
            buf = bytearray()
            while chunk := resp.read(min(65536, max_bytes + 1 - len(buf))):
                buf.extend(chunk)
                if len(buf) > max_bytes:
                    raise MediaTooLargeError("media exceeds max_bytes")
            data = bytes(buf)
            enc = rh.get("content-encoding", "").lower()
            if data and not binary and enc in {"gzip", "deflate"}:
                data = (gzip.decompress if enc == "gzip" else zlib.decompress)(data)[: max_bytes + 1]
            if len(data) > max_bytes:
                raise MediaTooLargeError("media exceeds max_bytes")
            return data, rh, getattr(resp, "status", 200)
    except MediaTooLargeError:
        raise
    except urllib.error.HTTPError as exc:
        raise UpstreamError(f"HTTP {exc.code} for {url}") from exc
    except Exception as exc:
        raise UpstreamError(str(exc)) from exc


def fetch_json(url: str, hdrs: dict[str, str] | None = None, timeout: float = 12.0, max_b: int = 2 << 20, proxy: str = "") -> dict[str, Any]:
    return json.loads(http_fetch(url, hdrs, timeout, max_b, proxy)[0])


def fetch_html(url: str, hdrs: dict[str, str] | None = None, timeout: float = 12.0, max_b: int = 4 << 20, proxy: str = "") -> str:
    body, rh, _ = http_fetch(url, hdrs, timeout, max_b, proxy)
    m = re.search(r"charset=([^\s;]+)", rh.get("content-type", ""), re.I)
    try:
        return body.decode(m.group(1).strip("\"'") if m else "utf-8", errors="replace")
    except LookupError:
        return body.decode("utf-8", errors="replace")


def expand_short_url(raw_url: str, timeout: float = 6.0, proxy: str = "") -> str:
    cur = raw_url
    for _ in range(5):
        u = urllib.parse.urlparse(cur)
        host = (u.hostname or "").lower()
        if host in {"b23.tv", "bili2233.cn"} and (m := RE_BVID.search(u.path)):
            return f"https://www.bilibili.com/video/{m.group(0)}" + (f"?{u.query}" if u.query else "")
        if host not in SHORTENERS:
            return cur
        req = urllib.request.Request(cur, headers={"User-Agent": MOBILE_UA}, method="GET")
        try:
            with _build_opener(cur, proxy, follow=False).open(req, timeout=timeout) as resp:
                loc = resp.headers.get("Location")
        except urllib.error.HTTPError as exc:
            loc = exc.headers.get("Location") if exc.headers else None
        except Exception:
            return cur
        if not loc:
            return cur
        cur = urllib.parse.urljoin(cur, loc)
    return cur


class Extractor:
    def __init__(self) -> None:
        self.bili_api = "https://api.bilibili.com"
        self.bili_web = "https://www.bilibili.com"
        self.bili_live_api = "https://api.live.bilibili.com"
        self.douyin_share = "https://www.iesdouyin.com"
        self.weibo_mobile = "https://m.weibo.cn"
        self.netease_api = "https://music.163.com"
        self.twitter_api = "https://api.fxtwitter.com"
        self.twitter_fallback = "https://api.vxtwitter.com"
        self._lock = threading.Lock()
        self._wbi: tuple[str, float, float] = ("", 0.0, 0.0)
        self._buvid: tuple[str, float, float] = ("", 0.0, 0.0)

    def _ensure_bili_session(self, hdrs: dict[str, str], timeout: float, proxy: str) -> tuple[str, str]:
        now = time.time()
        with self._lock:
            need_w = (not self._wbi[0] or now > self._wbi[1]) and now > self._wbi[2]
            need_b = (not self._buvid[0] or now > self._buvid[1]) and now > self._buvid[2]
            if not need_w and not need_b:
                return self._wbi[0], self._buvid[0]

        def _wbi() -> str:
            img = dig(fetch_json(f"{self.bili_api}/x/web-interface/nav", hdrs, min(timeout, 3.0), 512 << 10, proxy), "data", "wbi_img") or {}
            ik, sk = extract_wbi_stem(img.get("img_url", "")), extract_wbi_stem(img.get("sub_url", ""))
            return derive_wbi_mixin_key(ik, sk) if ik and sk else ""

        def _spi() -> str:
            d = fetch_json(f"{self.bili_api}/x/frontend/finger/spi", hdrs, min(timeout, 3.0), 256 << 10, proxy)
            b3, b4 = (dig(d, "data", "b_3") or "").strip(), (dig(d, "data", "b_4") or "").strip()
            return (f"buvid3={b3}; buvid4={b4}" if b4 else f"buvid3={b3}") if d.get("code") == 0 and b3 else ""

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            fw, fs = (pool.submit(_wbi) if need_w else None), (pool.submit(_spi) if need_b else None)
            now2 = time.time()
            for attr, fut, ttl, fttl in (("_wbi", fw, 43200, 120), ("_buvid", fs, 86400, 300)):
                if not fut:
                    continue
                try:
                    val = fut.result()
                except Exception:
                    val = ""
                with self._lock:
                    cur = getattr(self, attr)
                    setattr(self, attr, (val, now2 + ttl, 0.0) if val else (cur[0], cur[1], now2 + fttl))
        with self._lock:
            return self._wbi[0], self._buvid[0]

    def _bili_wbi_data(
        self, wbi_path: str, fb_url: str, params: dict[str, Any], mk: str,
        hdrs: dict[str, str], timeout: float, proxy: str,
    ) -> dict[str, Any] | None:
        urls = ([f"{self.bili_api}{wbi_path}?{sign_wbi_params(params, mk)}"] if mk else []) + [fb_url]
        for u in urls:
            try:
                j = fetch_json(u, hdrs, timeout, 1 << 20, proxy)
                if j.get("code") == 0:
                    return j.get("data") or {}
            except Exception:
                continue
        return None

    def extract(self, req: dict[str, Any]) -> dict[str, Any]:
        orig = (req.get("url") or "").strip()
        if not orig.startswith(("http://", "https://")):
            raise UnsupportedError("invalid or empty url")
        timeout, deep = float(req.get("timeout_sec") or 12.0), bool(req.get("deep", True))
        cookies = req.get("cookies") if isinstance(req.get("cookies"), dict) else {}
        proxy = (req.get("proxy_url") or "").strip()
        tw_base = (req.get("twitter_api_base") or "").strip()
        target = expand_short_url(orig, min(timeout, 6.0), proxy)
        plat = (req.get("platform") or "").strip().lower() or detect_platform(orig) or detect_platform(target)
        handlers = {
            "bilibili": lambda: self._extract_bilibili(orig, target, deep, cookies.get("bilibili", ""), timeout, proxy),
            "douyin": lambda: self._extract_douyin(orig, target, cookies.get("douyin", ""), timeout, proxy),
            "xiaohongshu": lambda: self._extract_xiaohongshu(orig, target, cookies.get("xiaohongshu", ""), timeout, proxy),
            "weibo": lambda: self._extract_weibo(orig, target, cookies.get("weibo", ""), timeout, proxy),
            "kuaishou": lambda: self._extract_kuaishou(orig, target, cookies.get("kuaishou", ""), timeout, proxy),
            "netease": lambda: self._extract_netease(orig, target, timeout, proxy),
            "twitter": lambda: self._extract_twitter(orig, target, tw_base or self.twitter_api, timeout, proxy),
        }
        err: Exception | None = None
        fn = handlers.get(plat)
        if fn:
            try:
                return fn()
            except Exception as exc:
                err = exc
        if yt_dlp is not None:
            try:
                return self._extract_ytdlp(orig, target, plat or "generic", cookies.get(plat, ""), timeout, proxy)
            except Exception as yexc:
                err = err or (yexc if fn else UnsupportedError(str(yexc)))
        if err is None:
            raise UnsupportedError(f"unsupported platform: {plat or 'unknown'}")
        raise err

    # --- Bilibili ---

    def _extract_bilibili(self, orig: str, target: str, deep: bool, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        u = urllib.parse.urlparse(target)
        hdr = {"Referer": "https://www.bilibili.com/", "Origin": "https://www.bilibili.com"}
        if ck.strip():
            hdr["Cookie"] = ck.strip()
        host = (u.hostname or "").lower()
        if host == "live.bilibili.com" and (m := RE_LIVE.match(u.path)):
            return self._bili_live(orig, m.group(1), hdr, timeout, proxy)
        if m := RE_BANGUMI.search(u.path):
            return self._bili_bangumi(orig, m.group(1).lower(), m.group(2), hdr, timeout, proxy)
        bv = RE_BVID.search(target)
        av = None if bv else RE_AVID.search(u.path)
        if bv or av:
            q = urllib.parse.parse_qs(u.query)
            p_raw = (q.get("p") or [""])[0]
            page = int(p_raw) if p_raw.isdigit() and int(p_raw) >= 1 else 1
            return self._bili_video(
                orig, bv.group(0) if bv else "", av.group(1) if av else "",
                page, self._bili_start_sec(q), deep, hdr, ck, timeout, proxy,
            )
        if (host == "t.bilibili.com" or "/opus/" in u.path.lower()) and (m := RE_OPUS.search(u.path)):
            return self._bili_opus(orig, m.group(1), hdr, ck, timeout, proxy)
        if m := RE_ARTICLE.search(u.path):
            return self._bili_article(orig, m.group(1), hdr, timeout, proxy)
        raise UnsupportedError("unsupported bilibili url")

    @staticmethod
    def _bili_start_sec(q: dict[str, list[str]]) -> int:
        if t := (q.get("t") or [""])[0].strip():
            try:
                return max(0, int(float(t)))
            except ValueError:
                if (m := RE_HMS.match(t)) and any(m.groups()):
                    return int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + int(m.group(3) or 0)
        sp = (q.get("start_progress") or [""])[0].strip()
        return int(sp) // 1000 if sp.isdigit() and int(sp) >= 1000 else 0

    def _bili_video(
        self, orig: str, bvid: str, aid: str, page: int, start: int, deep: bool,
        base_hdr: dict[str, str], user_ck: str, timeout: float, proxy: str,
    ) -> dict[str, Any]:
        qp = f"bvid={urllib.parse.quote(bvid)}" if bvid else f"aid={urllib.parse.quote(aid)}"
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            fv = pool.submit(fetch_json, f"{self.bili_api}/x/web-interface/view?{qp}", base_hdr, timeout, 2 << 20, proxy)
            fs = pool.submit(self._ensure_bili_session, base_hdr, timeout, proxy)
            view, (mk, gck) = fv.result(), fs.result()
        d = view.get("data") or {}
        if view.get("code") != 0 or not (d.get("title") or "").strip():
            raise UpstreamError(f"bilibili view code={view.get('code')}")
        hdr = dict(base_hdr)
        if merged := merge_bili_cookie(user_ck, gck):
            hdr["Cookie"] = merged
        pages = d.get("pages") or []
        cid, dur, part = int(d.get("cid") or 0), int(d.get("duration") or 0), ""
        if 1 < page <= len(pages):
            p = pages[page - 1]
            cid, dur, part = int(p.get("cid") or cid), int(p.get("duration") or dur), (p.get("part") or "").strip()
        elif not cid and pages:
            cid = int(pages[0].get("cid") or 0)

        rbvid, raid = d.get("bvid") or bvid, int(d.get("aid") or 0)
        canon = (f"https://www.bilibili.com/video/{rbvid}" if rbvid else f"https://www.bilibili.com/video/av{raid}") + (f"?p={page}" if page > 1 else "")
        staff = [s["name"].strip() for s in (d.get("staff") or [])[:4] if (s.get("name") or "").strip()]
        if len(staff) > 1:
            author = " / ".join(staff) + (f" 等{len(d['staff'])}人" if len(d.get("staff") or []) > 4 else "")
        else:
            author = (dig(d, "owner", "name") or "").strip()
        st = d.get("stat") or {}
        stats = fmt_stats(
            [(st.get("view"), "播放"), (st.get("danmaku"), "弹幕"), (st.get("like"), "赞"), (st.get("coin"), "币"), (st.get("favorite"), "藏")],
            d.get("tname", ""), f"时长 {fmt_dur(dur)}",
        )
        pub = ts_date(d.get("pubdate"))

        sub_t = min(timeout, 8.0 if deep else 3.2)
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            fai = pool.submit(self._bili_ai, rbvid, cid, int(dig(d, "owner", "mid") or 0), mk, hdr, sub_t, proxy) if cid and rbvid and mk else None
            fsub = pool.submit(self._bili_subtitles, rbvid, cid, mk, hdr, sub_t, proxy) if cid and rbvid else None
            frep = pool.submit(self._bili_replies, raid, 5 if deep else 3, mk, hdr, sub_t, proxy) if raid else None
            ai_sum, ai_out = fai.result() if fai else ("", "")
            vps, sub_plain, sub_ts, sub_lang = fsub.result() if fsub else ([], "", "", "")
            pinned, top_short, top_raw = frep.result() if frep else ("", [], [])

        title = d["title"].strip() + (f" [P{page}: {part}]" if part and part not in d["title"] else "")
        desc = "" if (dc := collapse(d.get("desc", ""))) == "-" else dc
        dyn = "" if (dn := collapse(d.get("dynamic", ""))) in ("-", desc) else dn
        argue = collapse(dig(d, "argue_info", "argue_msg") or "")
        page_lines = "\n".join(
            f"  P{p['page']} ({fmt_dur(p.get('duration', 0))}): {p.get('part', '')}{' [CURRENT]' if p['page'] == page else ''}"
            for p in pages[:15]
        )
        raw_parts = [
            f"Bilibili {rbvid}\nTitle: {title}\nUP: {author} | {stats}" + (f" | Published: {pub}" if pub else ""),
            f"Collection: {dig(d, 'ugc_season', 'title').strip()}" if dig(d, "ugc_season", "title") else "",
            f"Official Notice: {argue}" if argue else "",
            f"Description: {desc}" if desc else "",
            f"Author Note: {dyn}" if dyn else "",
            f"Pages:\n{page_lines}" if len(pages) > 1 else "",
            ("Chapters:\n" + "\n".join(f"  - {v}" for v in vps)) if vps else "",
            ("\nAI Summary:\n" + (f"  {ai_sum}\n" if ai_sum else "") + ai_out) if (ai_sum or ai_out) else "",
            f"\nUP Pinned Comment:\n  {pinned}" if pinned else "",
            ("\nTop Comments:\n" + "\n".join(f"  - {x}" for x in top_raw)) if top_raw else "",
            f"\nSubtitles{f' ({sub_lang})' if sub_lang else ''}:\n{clip(sub_ts, 24000)}" if sub_ts else "",
        ]
        raw_text = "\n".join(x for x in raw_parts if x).strip()
        extra = [x for x in [
            f"字幕摘录: {clip(sub_plain, 260)}" if not ai_sum and sub_plain else "",
            f"UP置顶: {clip(pinned, 140)}" if pinned else "",
        ] + top_short[:2] if x]
        summary = clip(ai_sum, 240) if ai_sum else " | ".join(
            x for x in [clip(desc or dyn, 220), collapse(clip(" ".join(extra), 240))] if x
        )
        if start > 0:
            tag, win = fmt_dur(start), self._transcript_window(sub_ts, start)
            note = f"[空降定位 {tag}] {clip(win, 240)}" if win else f"[空降定位 {tag}]"
            summary = f"{note} | {summary}" if summary else note
            if win:
                raw_text = f"Requested Timestamp Focus ({tag}):\n  {clip(win, 900)}\n\n{raw_text}"
        return make_result(
            "bilibili", orig, canonical_url=canon, title=title, author=author, summary=summary, raw_text=raw_text,
            stats=stats, published_at=pub, duration_sec=dur, cover_url=norm_https(d.get("pic", ""), True),
            cover_headers={"Referer": "https://www.bilibili.com/"}, bvid=rbvid, cid=cid, has_subtitles=bool(sub_ts),
        )

    def _bili_ai(self, bvid: str, cid: int, up_mid: int, mk: str, hdr: dict[str, str], timeout: float, proxy: str) -> tuple[str, str]:
        try:
            p = {"bvid": bvid, "cid": cid} | ({"up_mid": up_mid} if up_mid > 0 else {})
            j = fetch_json(f"{self.bili_api}/x/web-interface/view/conclusion/get?{sign_wbi_params(p, mk)}", hdr, timeout, 512 << 10, proxy)
            if j.get("code") != 0 or dig(j, "data", "code") != 0:
                return "", ""
            mr = dig(j, "data", "model_result") or {}
            out = []
            for sec in (mr.get("outline") or [])[:12]:
                if t := collapse(sec.get("title", "")):
                    out.append(f"  [{fmt_dur(sec.get('timestamp', 0))}] {t}")
                for pt in (sec.get("part_outline") or [])[:6]:
                    if c := collapse(pt.get("content", "")):
                        out.append(f"    - [{fmt_dur(pt.get('timestamp', 0))}] {c}")
            return collapse(mr.get("summary", "")), "\n".join(out)
        except Exception:
            return "", ""

    def _bili_subtitles(self, bvid: str, cid: int, mk: str, hdr: dict[str, str], timeout: float, proxy: str) -> tuple[list[str], str, str, str]:
        fb = f"{self.bili_api}/x/player/v2?bvid={urllib.parse.quote(bvid)}&cid={cid}"
        pl = self._bili_wbi_data("/x/player/wbi/v2", fb, {"bvid": bvid, "cid": cid}, mk, hdr, timeout, proxy)
        if not pl:
            return [], "", "", ""
        vps = [f"[{fmt_dur(v.get('from', 0))}] {c}" for v in (pl.get("view_points") or [])[:12] if (c := collapse(v.get("content", "")))]
        subs = [s for s in (dig(pl, "subtitle", "subtitles") or []) if (s.get("subtitle_url") or "").strip()]
        if not subs:
            return vps, "", "", ""

        def _prio(s: dict[str, Any]) -> int:
            l, d = (s.get("lan") or "").lower(), (s.get("lan_doc") or "").lower()
            if l in {"zh-cn", "zh-hans"}:
                return 100
            if l == "ai-zh":
                return 90
            if l in {"zh-hk", "zh-tw", "zh-hant"}:
                return 80
            if l.startswith("zh") or "中文" in d:
                return 75
            if l in {"en-us", "en"}:
                return 50
            return 40 if l.startswith("en") or l == "ai-en" else 10

        chosen = max(subs, key=_prio)
        try:
            segs = fetch_json(norm_https(chosen["subtitle_url"], True), None, timeout, 3 << 20, proxy).get("body") or []
        except Exception:
            return vps, "", "", ""
        plain, ts_lines, last_m = [], [], -999
        for seg in segs:
            if not (txt := collapse(seg.get("content", ""))):
                continue
            plain.append(txt)
            cur = max(0, int(seg.get("from") or 0))
            if last_m < 0 or cur - last_m >= 45:
                ts_lines.append(f"[{fmt_dur(cur)}] {txt}")
                last_m = cur
            else:
                ts_lines[-1] += " " + txt
        return vps, " ".join(plain), "\n".join(ts_lines), first(chosen.get("lan_doc"), chosen.get("lan"))

    def _bili_replies(self, aid: int, limit: int, mk: str, hdr: dict[str, str], timeout: float, proxy: str) -> tuple[str, list[str], list[str]]:
        p = {"type": 1, "oid": aid, "mode": 3, "pagination_str": '{"offset":""}', "plat": 1, "web_location": 1315875}
        fb = f"{self.bili_api}/x/v2/reply?type=1&oid={aid}&sort=2&ps={limit + 3}"
        data = self._bili_wbi_data("/x/v2/reply/wbi/main", fb, p, mk, hdr, timeout, proxy)
        if not data:
            return "", [], []
        top = dig(data, "top", "upper") or dig(data, "upper", "top")
        pinned = collapse(dig(top, "content", "message") or "")
        short, raw = [], []
        for r in data.get("replies") or []:
            msg = collapse(dig(r, "content", "message") or "")
            no_em = RE_EMOTE.sub("", msg).strip()
            if len(no_em) <= 1 or (len(no_em) <= 6 and no_em.lower() in LOW_REPLIES) or (pinned and msg == pinned):
                continue
            un = dig(r, "member", "uname") or ""
            raw.append(f"{un} (♥{int(r.get('like') or 0)}): {msg}")
            short.append(f"热评({un}): {clip(msg, 95)}")
            if len(raw) >= limit:
                break
        return pinned, short, raw

    @staticmethod
    def _transcript_window(sub_ts: str, target: int) -> str:
        matched, closest, best = [], "", 1 << 30
        for line in (sub_ts or "").splitlines():
            if not (m := RE_TS_LINE.search(line)):
                continue
            a, b, c = int(m.group(1)), int(m.group(2)), m.group(3)
            sec = a * 3600 + b * 60 + int(c) if c else a * 60 + b
            if abs(sec - target) < best:
                best, closest = abs(sec - target), line.strip()
            if max(0, target - 20) <= sec <= target + 90:
                matched.append(line.strip())
        return " ".join(matched) if matched else (closest if best <= 120 else "")

    def _bili_opus(self, orig: str, oid: str, base_hdr: dict[str, str], user_ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        mk, gck = self._ensure_bili_session(base_hdr, timeout, proxy)
        hdr = dict(base_hdr) | ({"Cookie": m} if (m := merge_bili_cookie(user_ck, gck)) else {})
        img_hdr = {"Referer": "https://www.bilibili.com/"}
        p = {"id": oid, "features": "itemOpusStyle", "web_location": "333.1368"}
        fb = f"{self.bili_api}/x/polymer/web-dynamic/v1/detail?id={oid}&features=itemOpusStyle"
        data = self._bili_wbi_data("/x/polymer/web-dynamic/v1/detail", fb, p, mk, hdr, timeout, proxy)
        if data and (item := data.get("item")):
            return self._parse_bili_opus_api(orig, oid, item, img_hdr)
        st = extract_js_json(fetch_html(f"{self.bili_web}/opus/{oid}", hdr, timeout, 4 << 20, proxy), "window.__INITIAL_STATE__")
        if not st:
            raise UpstreamError("bilibili opus blocked")
        author, title, lines, images, seen = "", "", [], [], set()
        likes = comments = forwards = 0
        for m in dig(st, "detail", "modules") or []:
            mt = m.get("module_type")
            if mt == "MODULE_TYPE_AUTHOR":
                author = (dig(m, "module_author", "name") or "").strip()
            elif mt == "MODULE_TYPE_TITLE":
                title = (dig(m, "module_title", "text") or "").strip()
            elif mt == "MODULE_TYPE_STAT":
                ms = m.get("module_stat") or {}
                likes, comments, forwards = int(dig(ms, "like", "count") or 0), int(dig(ms, "comment", "count") or 0), int(dig(ms, "forward", "count") or 0)
            elif mt in {"MODULE_TYPE_TOP", "MODULE_TYPE_CONTENT"}:
                pics = list(dig(m, "module_top", "display", "album", "pics") or [])
                for para in dig(m, "module_content", "paragraphs") or []:
                    words = "".join(dig(nd, "word", "words") or "" for nd in (dig(para, "text", "nodes") or [])).strip()
                    if words:
                        lines.append(words)
                    pics.extend(dig(para, "pic", "pics") or [])
                for pic in pics:
                    if (u := norm_https(pic.get("url", ""), True)) and u not in seen and len(images) < 9:
                        seen.add(u)
                        images.append(img_obj(u, img_hdr, pic.get("width"), pic.get("height")))
        full = "\n".join(lines).strip()
        if not title and not full and not images:
            raise UnsupportedError("empty bilibili opus ssr")
        title = title or clip(collapse(full), 48) or f"B站动态 {oid}"
        stats = fmt_stats([(likes, "赞"), (comments, "评"), (forwards, "转发")], f"含{len(images)}张图" if images else "")
        return make_result(
            "bilibili", orig, canonical_url=f"https://www.bilibili.com/opus/{oid}", title=title, author=author,
            stats=stats, summary=clip(collapse(full), 280),
            raw_text=f"Bilibili Dynamic {oid}\nAuthor: {author}\nTitle: {title}\nStats: {stats}\nContent:\n{clip(full, 6000)}",
            cover_url=images[0]["url"] if images else "", cover_headers=img_hdr, images=images,
        )

    @staticmethod
    def _parse_bili_opus_api(orig: str, oid: str, item: dict[str, Any], img_hdr: dict[str, str]) -> dict[str, Any]:
        def _pics(maj: dict[str, Any]) -> list[dict[str, Any]]:
            raw = dig(maj, "opus", "pics") or [
                {"url": x.get("src"), "width": x.get("width", 0), "height": x.get("height", 0)}
                for x in (dig(maj, "draw", "items") or [])
            ]
            return [img_obj(u, img_hdr, x.get("width"), x.get("height")) for x in raw[:9] if (u := norm_https(x.get("url", ""), True))]

        mods = item.get("modules") or {}
        md = mods.get("module_dynamic") or {}
        maj = md.get("major") or {}
        arch = maj.get("archive") or {}
        author = (dig(mods, "module_author", "name") or "").strip()
        title = (dig(maj, "opus", "title") or "").strip()
        text = first(dig(maj, "opus", "summary", "text"), dig(md, "desc", "text"))
        images = _pics(maj)
        cover = images[0]["url"] if images else norm_https(arch.get("cover", ""), True)
        rep_a, rep_t = "", ""
        if o := item.get("orig"):
            om = o.get("modules") or {}
            omd = om.get("module_dynamic") or {}
            omaj = omd.get("major") or {}
            rep_a = (dig(om, "module_author", "name") or "").strip()
            o_arch = dig(omaj, "archive", "title") or ""
            rep_t = first(dig(omaj, "opus", "summary", "text"), dig(omd, "desc", "text"), f"[视频] {o_arch}" if o_arch else "")
            images = images or _pics(omaj)
            cover = cover or (images[0]["url"] if images else norm_https(dig(omaj, "archive", "cover") or "", True))
        full = (text + (f"\n转发自 @{rep_a}: {collapse(rep_t)}" if rep_t else "")).strip()
        if not title and not full and not images:
            raise UnsupportedError("empty bilibili opus")
        ms = mods.get("module_stat") or {}
        stats = fmt_stats(
            [(dig(ms, "like", "count"), "赞"), (dig(ms, "comment", "count"), "评"), (dig(ms, "forward", "count"), "转发")],
            f"含{len(images)}张图" if images else "",
        )
        title = title or arch.get("title") or clip(collapse(full), 48)
        return make_result(
            "bilibili", orig, canonical_url=f"https://www.bilibili.com/opus/{oid}", title=title, author=author,
            stats=stats, summary=clip(collapse(full), 280),
            raw_text=f"Bilibili Dynamic {oid}\nAuthor: {author}\nTitle: {title}\nStats: {stats}\nContent:\n{clip(full, 6000)}",
            cover_url=cover, cover_headers=img_hdr, images=images, repost_author=rep_a, repost_text=collapse(rep_t),
        )

    def _bili_article(self, orig: str, cvid: str, hdr: dict[str, str], timeout: float, proxy: str) -> dict[str, Any]:
        j = fetch_json(f"{self.bili_api}/x/article/viewinfo?id={cvid}", hdr, timeout, 1 << 20, proxy)
        d = j.get("data") or {}
        if j.get("code") != 0 or not (d.get("title") or "").strip():
            raise UnsupportedError("empty bilibili article")
        body_txt = ""
        try:
            html_s = fetch_html(f"{self.bili_web}/read/cv{cvid}", hdr, min(timeout, 5.0), 2 << 20, proxy)
            meta, _, body_txt = parse_html(html_s, {"article-content"}, {"article-holder", "opus-module-content", "read-article-holder"})
            body_txt = body_txt or collapse(first(meta.get("description"), meta.get("og:description")))
        except Exception:
            pass
        st = d.get("stats") or {}
        stats = fmt_stats([(st.get("view"), "阅读"), (st.get("like"), "赞"), (st.get("coin"), "币"), (st.get("favorite"), "藏")], "专栏")
        cover = norm_https(first(d.get("banner_url"), (d.get("image_urls") or [""])[0]), True)
        raw = f"Bilibili Article cv{cvid}\nTitle: {d['title']}\nAuthor: {d.get('author_name', '')}\nStats: {stats}"
        if body_txt:
            raw += f"\n\nContent:\n{clip(body_txt, 7500)}"
        return make_result(
            "bilibili", orig, canonical_url=f"https://www.bilibili.com/read/cv{cvid}", title=d["title"].strip(),
            author=(d.get("author_name") or "").strip(), stats=stats, summary=clip(body_txt, 280),
            raw_text=raw, cover_url=cover, cover_headers={"Referer": "https://www.bilibili.com/"},
        )

    def _bili_bangumi(self, orig: str, kind: str, bid: str, hdr: dict[str, str], timeout: float, proxy: str) -> dict[str, Any]:
        q = f"{'ep_id' if kind == 'ep' else 'season_id'}={bid}"
        j = fetch_json(f"{self.bili_api}/pgc/view/web/season?{q}", hdr, timeout, 2 << 20, proxy)
        r = j.get("result") or {}
        if j.get("code") != 0 or not (r.get("title") or "").strip():
            raise UnsupportedError("empty bilibili bangumi")
        title, cover = r["title"].strip(), norm_https(r.get("cover", ""), True)
        if kind == "ep":
            for ep in r.get("episodes") or []:
                if str(ep.get("id")) == bid:
                    lbl = " ".join(x for x in [(ep.get("title") or "").strip(), (ep.get("long_title") or "").strip()] if x)
                    title = f"{title} 第{lbl}话" if lbl else title
                    cover = norm_https(ep.get("cover", ""), True) or cover
                    break
        st, score = r.get("stat") or {}, dig(r, "rating", "score") or 0
        stats = fmt_stats(
            [(st.get("views"), "播放"), (st.get("favorites"), "追番")],
            f"评分 {score:.1f}" if score > 0 else "",
            (dig(r, "new_ep", "desc") or "").strip(),
        )
        ev = collapse(r.get("evaluate", ""))
        return make_result(
            "bilibili", orig, canonical_url=f"https://www.bilibili.com/bangumi/play/{kind}{bid}", title=title,
            stats=stats, summary=clip(ev, 280),
            raw_text=f"Bilibili Bangumi {kind}{bid}\nTitle: {title}\nStats: {stats}\nSynopsis:\n{ev}",
            cover_url=cover, cover_headers={"Referer": "https://www.bilibili.com/"},
        )

    def _bili_live(self, orig: str, room_id: str, hdr: dict[str, str], timeout: float, proxy: str) -> dict[str, Any]:
        j = fetch_json(f"{self.bili_live_api}/room/v1/Room/get_info?room_id={room_id}", hdr, timeout, 1 << 20, proxy)
        d = j.get("data") or {}
        if j.get("code") != 0 or not (d.get("title") or "").strip():
            raise UnsupportedError("empty bilibili live")
        anchor = ""
        if d.get("uid"):
            try:
                mj = fetch_json(f"{self.bili_live_api}/live_user/v1/Master/info?uid={d['uid']}", hdr, min(timeout, 2.5), 256 << 10, proxy)
                anchor = (dig(mj, "data", "info", "uname") or "").strip()
            except Exception:
                pass
        ls, area, parea = int(d.get("live_status") or 0), d.get("area_name") or "", d.get("parent_area_name") or ""
        area_lbl = f"{parea}/{area}" if parea and area and parea != area else area
        stats = fmt_stats([(d.get("online") if ls == 1 else 0, "人气"), (d.get("attention"), "粉丝")], {1: "直播中", 2: "轮播中"}.get(ls, "未开播"), area_lbl)
        desc, cid = collapse(strip_html(d.get("description", ""))), str(d.get("room_id") or room_id)
        lt = d.get("live_time") or ""
        return make_result(
            "bilibili", orig, canonical_url=f"https://live.bilibili.com/{cid}", title=d["title"].strip(), author=anchor,
            published_at=lt if ls == 1 and not lt.startswith("0000") else "", stats=stats, summary=clip(desc, 220),
            raw_text=f"Bilibili Live Room {cid}\nTitle: {d['title']}\nStreamer: {anchor}\nStatus: {stats}\nDescription: {desc}",
            cover_url=norm_https(first(d.get("keyframe"), d.get("user_cover")), True),
            cover_headers={"Referer": "https://www.bilibili.com/"},
        )

    # --- Douyin, Xiaohongshu, Weibo, Kuaishou, Netease, Twitter ---

    def _extract_douyin(self, orig: str, target: str, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        u = urllib.parse.urlparse(target)
        is_note = "/note/" in u.path.lower() or "/slides/" in u.path.lower()
        aid = m.group(1) if (m := RE_DOUYIN_ID.search(u.path)) else first((urllib.parse.parse_qs(u.query).get("modal_id") or [""])[0])
        if not aid.isdigit():
            raise UnsupportedError("douyin aweme_id not found")
        base = self.douyin_share.rstrip("/")
        path = f"/share/{'slides' if is_note else 'video'}/{aid}/"
        hdr = {"User-Agent": MOBILE_UA, "Referer": base + "/"} | ({"Cookie": ck.strip()} if ck.strip() else {})
        try:
            html_str = fetch_html(base + path, hdr, timeout, 4 << 20, proxy)
        except UpstreamError:
            if not is_note:
                raise
            html_str = fetch_html(f"{base}/share/video/{aid}/", hdr, timeout, 4 << 20, proxy)
        router = extract_js_json(html_str, "window._ROUTER_DATA") or {}
        item = None
        for k, v in (router.get("loaderData") or {}).items():
            if any(t in k.lower() for t in ("video", "note", "slides")):
                if items := dig(v, "videoInfoRes", "item_list"):
                    item = items[0]
                    break
        if not item:
            return self._douyin_ssr(orig, base + path, aid, is_note, timeout, proxy)
        desc, author = collapse(item.get("desc", "")), (dig(item, "author", "nickname") or "").strip()
        dur = int((item.get("duration") or dig(item, "video", "duration") or 0) // 1000)
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://www.iesdouyin.com/"}
        images = [img_obj(u_s, mhdr, im.get("width"), im.get("height")) for im in (item.get("images") or [])[:9] if (u_s := pick_img(im.get("url_list") or []))]
        video = None
        if not images and (play_urls := dig(item, "video", "play_addr", "url_list")):
            vurl = play_urls[0].strip().replace("/playwm/", "/play/", 1).replace("playwm", "play", 1)
            if vurl:
                vo = item.get("video") or {}
                video = vid_obj(vurl, mhdr, dur, vo.get("width"), vo.get("height"))
        cover = images[0]["url"] if images else norm_https(first(*(dig(item, "video", "cover", "url_list") or [])))
        st = item.get("statistics") or {}
        stats = fmt_stats(
            [(st.get("digg_count"), "赞"), (st.get("comment_count"), "评"), (st.get("collect_count"), "藏"), (st.get("share_count"), "转")],
            f"图文 {len(images)}张" if images else (f"时长 {fmt_dur(dur)}" if dur else ""),
        )
        pub, music = ts_date(item.get("create_time")), (dig(item, "music", "title") or "").strip()
        raw = "\n".join(x for x in [
            f"Douyin {aid}\nAuthor: {author}\nStats: {stats}",
            f"Published: {pub}" if pub else "",
            f"Music: {music}" if music else "",
            f"\nContent:\n{desc}" if desc else "",
        ] if x)
        return make_result(
            "douyin", orig, canonical_url=f"https://www.douyin.com/{'note' if images else 'video'}/{aid}",
            title=clip(desc, 60) or (f"{author} 的抖音作品" if author else f"抖音作品 {aid}"), author=author,
            summary=clip(desc, 300), raw_text=raw, stats=stats, published_at=pub, duration_sec=dur,
            cover_url=cover, cover_headers=mhdr, images=images, video=video,
        )

    def _douyin_ssr(self, orig: str, share_url: str, aid: str, is_note: bool, timeout: float, proxy: str) -> dict[str, Any]:
        meta, pg_t, _ = parse_html(fetch_html(share_url, {"User-Agent": BOT_UA}, timeout, 4 << 20, proxy))
        title = re.sub(r"\s*-\s*抖音$", "", first(meta.get("lark:url:video_title"), meta.get("og:title"), pg_t)).strip()
        if not title or title.startswith(("在抖音记录美好生活", "抖音-记录美好生活")) or any(b in title.lower() for b in BLOCKED_TITLES):
            raise UpstreamError("douyin blocked")
        desc = first(meta.get("description"), meta.get("og:description"))
        author, pub, like_s = "", "", ""
        if m := RE_DOUYIN_META.search(desc):
            author, d8 = m.group(1).strip(), m.group(2)
            pub = f"{d8[:4]}-{d8[4:6]}-{d8[6:8]}"
            like_s = f"{m.group(3).strip()}赞" if m.group(3) and m.group(3).strip() else ""
        return make_result(
            "douyin", orig, canonical_url=f"https://www.douyin.com/{'note' if is_note else 'video'}/{aid}",
            title=clip(title, 60), author=author, published_at=pub, stats=like_s,
            summary=clip(desc.split(" - ")[0] if " - " in desc else title, 300),
            raw_text=f"Douyin {aid}\nTitle: {title}\nAuthor: {author}\nPublished: {pub}\n\n{desc}".strip(),
            cover_url=norm_https(first(meta.get("lark:url:video_cover_image_url"), meta.get("og:image"))),
            cover_headers={"User-Agent": BROWSER_UA, "Referer": "https://www.douyin.com/"},
        )

    def _extract_xiaohongshu(self, orig: str, target: str, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        nid_hint = m.group(1) if (m := RE_XHS_ID.search(urllib.parse.urlparse(target).path)) else ""
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://www.xiaohongshu.com/"}
        hdr = dict(mhdr) | ({"Cookie": ck.strip()} if ck.strip() else {})
        html_str = fetch_html(target, hdr, timeout, 5 << 20, proxy)
        if (st := extract_js_json(html_str, "window.__INITIAL_STATE__")) and (res := self._parse_xhs_state(orig, st, nid_hint, mhdr)):
            return res
        if ck.strip():
            try:
                pc_html = fetch_html(target, dict(hdr, **{"User-Agent": BROWSER_UA}), timeout, 5 << 20, proxy)
                if (st := extract_js_json(pc_html, "window.__INITIAL_STATE__")) and (res := self._parse_xhs_state(orig, st, nid_hint, mhdr)):
                    return res
                html_str = pc_html
            except Exception:
                pass
        meta, _, _ = parse_html(html_str)
        title = re.sub(r"\s*-\s*小红书$", "", meta.get("og:title", "")).strip()
        desc = first(meta.get("og:description"), meta.get("description"))
        if (not title and not desc) or any(b in title.lower() for b in BLOCKED_TITLES):
            raise UpstreamError("xiaohongshu blocked")
        cover = norm_https(meta.get("og:image", ""))
        return make_result(
            "xiaohongshu", orig, canonical_url=f"https://www.xiaohongshu.com/explore/{nid_hint}" if nid_hint else target,
            title=clip(title, 90), summary=clip(desc, 300), raw_text=f"Xiaohongshu Note {nid_hint}\nTitle: {title}\n\n{desc}",
            cover_url=cover, cover_headers=mhdr, images=[img_obj(cover, mhdr)] if cover else [],
        )

    @staticmethod
    def _parse_xhs_state(orig: str, st: dict[str, Any], hint_id: str, mhdr: dict[str, str]) -> dict[str, Any] | None:
        def _has(n: Any) -> bool:
            return isinstance(n, dict) and bool(
                n.get("title") or n.get("desc") or n.get("imageList")
                or dig(n, "video", "consumer", "originVideoKey")
                or dig(n, "video", "media", "stream", "h264")
                or dig(n, "video", "media", "stream", "h265")
            )

        nd_map = dig(st, "note", "noteDetailMap") or {}
        cands = [
            dig(st, "noteData", "data", "noteData"),
            dig(st, "noteData", "noteData"),
            dig(nd_map, hint_id, "note"),
            *[dig(v, "note") for v in nd_map.values()],
            dig(st, "note", "note"),
        ]
        note = next((n for n in cands if _has(n)), None)
        if not note:
            return None
        nid = first(note.get("noteId"), hint_id)
        title = collapse(RE_XHS_TOPIC.sub(" ", note.get("title") or ""))
        desc = collapse(RE_XHS_TOPIC.sub(" ", note.get("desc") or ""))
        author = first(dig(note, "user", "nickName"), dig(note, "user", "nickname"))
        stream = dig(note, "video", "media", "stream") or {}
        s0 = (stream.get("h264") or stream.get("h265") or [None])[0]
        dur = int(dig(note, "video", "capa", "duration") or dig(note, "video", "media", "video", "duration") or ((s0.get("videoDuration", 0) // 1000) if s0 else 0))
        images = [
            img_obj(u_s, mhdr, im.get("width"), im.get("height"))
            for im in (note.get("imageList") or [])[:9]
            if (u_s := norm_https(first(im.get("urlDefault"), im.get("urlPre"), im.get("url"))))
        ]
        cover = norm_https(first(dig(note, "cover", "urlDefault"), dig(note, "cover", "urlPre"), dig(note, "cover", "url"))) or (images[0]["url"] if images else "")
        key = (dig(note, "video", "consumer", "originVideoKey") or "").strip()
        vurl = norm_https(s0["masterUrl"]) if s0 and s0.get("masterUrl") else (f"https://sns-video-bd.xhscdn.com/{key.lstrip('/')}" if key else "")
        video = vid_obj(vurl, mhdr, dur, (s0 or {}).get("width"), (s0 or {}).get("height")) if vurl else None
        info = note.get("interactInfo") or {}
        kind_tag = (f"视频 {fmt_dur(dur)}" if dur else "视频") if note.get("type") == "video" else (f"图文 {len(images)}张" if images else "")
        stats = fmt_stats(
            [(info.get("likedCount"), "赞"), (info.get("collectedCount"), "藏"), (info.get("commentCount"), "评")],
            kind_tag, f"IP:{note['ipLocation']}" if note.get("ipLocation") else "",
        )
        pub = ts_date(note.get("time"))
        tags = [f"#{t['name'].strip()}" for t in (note.get("tagList") or [])[:6] if (t.get("name") or "").strip()]
        title = title or clip(desc, 50)
        raw = "\n".join(x for x in [
            f"Xiaohongshu Note {nid}\nTitle: {title}\nAuthor: {author}\nStats: {stats}",
            f"Published: {pub}" if pub else "",
            f"Tags: {' '.join(tags)}" if tags else "",
            f"\nContent:\n{clip(desc, 6000)}" if desc else "",
        ] if x)
        return make_result(
            "xiaohongshu", orig, canonical_url=f"https://www.xiaohongshu.com/explore/{nid}" if nid else orig,
            title=title, author=author, published_at=pub, stats=stats, summary=clip(desc, 300), raw_text=raw,
            cover_url=cover, cover_headers=mhdr, images=images, video=video, duration_sec=dur,
        )

    def _extract_weibo(self, orig: str, target: str, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        path = urllib.parse.urlparse(target).path
        wid = ""
        if m := RE_WEIBO_STATUS.match(path):
            wid = m.group(1)
        elif (m := RE_WEIBO_BID.match(path)) and m.group(1).lower() not in {"detail", "status", "statuses", "profile", "home"}:
            wid = m.group(1)
        if not wid:
            raise UnsupportedError("weibo status id not found")
        base = self.weibo_mobile.rstrip("/")
        hdr = {
            "User-Agent": MOBILE_UA, "Accept": "application/json, text/plain, */*",
            "Referer": f"{base}/detail/{wid}", "X-Requested-With": "XMLHttpRequest", "MWeibo-Pwa": "1",
        } | ({"Cookie": ck.strip()} if ck.strip() else {})
        j = fetch_json(f"{base}/statuses/show?id={urllib.parse.quote(wid)}", hdr, timeout, 3 << 20, proxy)
        if j.get("ok") != 1 or not isinstance(j.get("data"), dict):
            raise UpstreamError("weibo blocked")
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://m.weibo.cn/"}

        def _parse(st: dict[str, Any], depth: int = 0) -> dict[str, Any]:
            clean = strip_html(first(dig(st, "longText", "longTextContent"), st.get("text")))
            author = (dig(st, "user", "screen_name") or "").strip()
            images = [img_obj(u_s, mhdr) for pic in (st.get("pics") or [])[:9] if (u_s := norm_https(first(dig(pic, "large", "url"), pic.get("url"))))]
            mi = dig(st, "page_info", "media_info") or {}
            vurl = norm_https(first(mi.get("mp4_720p_mp4"), mi.get("stream_url_hd"), mi.get("mp4_hd_url"), mi.get("stream_url"), mi.get("mp4_sd_url")))
            dur = int(mi.get("duration") or 0) if vurl else 0
            video = vid_obj(vurl, mhdr, dur) if vurl else None
            cover = images[0]["url"] if images else norm_https(dig(st, "page_info", "page_pic", "url") or "")
            rep_a, rep_t, full = "", "", clean
            if depth < 1 and isinstance(st.get("retweeted_status"), dict):
                rep = _parse(st["retweeted_status"], depth + 1)
                rep_a, rep_t = rep["author"], rep["summary"]
                full = f"{full}\n[转发 @{rep_a}]: {rep_t}".strip() if rep_t else full
                images, cover = images or rep["images"], cover or rep["cover_url"]
                if not video and rep["video"]:
                    video, dur = rep["video"], rep["duration_sec"]
            reg = (st.get("region_name") or "").removeprefix("发布于 ").strip()
            vid_tag = (f"视频 {fmt_dur(dur)}" if dur else "视频") if video else ""
            stats = fmt_stats(
                [(st.get("attitudes_count"), "赞"), (st.get("comments_count"), "评"), (st.get("reposts_count"), "转")],
                f"{len(images)}图" if images else "", vid_tag, reg,
            )
            pub = (st.get("created_at") or "").strip()
            try:
                pub = datetime.strptime(pub, "%a %b %d %H:%M:%S %z %Y").strftime("%Y-%m-%d")
            except ValueError:
                pub = pub[:10]
            cid = first(str(st.get("mid") or ""), str(st.get("id") or ""), str(st.get("bid") or ""), wid)
            return make_result(
                "weibo", orig, canonical_url=f"https://weibo.com/detail/{cid}",
                title=f"{author} 的微博" if author else clip(collapse(clean), 48), author=author, published_at=pub,
                stats=stats, summary=clip(collapse(full), 320),
                raw_text=f"Weibo {cid}\nAuthor: {author} | {stats}\nPublished: {pub}\n\n{clip(full, 6000)}",
                cover_url=cover, cover_headers=mhdr, images=images, video=video, duration_sec=dur,
                repost_author=rep_a, repost_text=rep_t,
            )

        res = _parse(j["data"])
        if not res["summary"] and not res["images"] and not res["video"]:
            raise UnsupportedError("empty weibo status")
        return res

    def _extract_kuaishou(self, orig: str, target: str, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://www.kuaishou.com/"}
        html_str = fetch_html(target, dict(mhdr) | ({"Cookie": ck.strip()} if ck.strip() else {}), timeout, 4 << 20, proxy)
        root = extract_js_json(html_str, "window.INIT_STATE") or extract_js_json(html_str, "window.__APOLLO_STATE__")
        photo = self._find_ks_photo(root)
        if not photo:
            raise UpstreamError("kuaishou photo not found")
        caption = collapse(str(photo.get("caption") or ""))
        author = first(photo.get("userName"), dig(photo, "user", "name"))
        pid = first(str(photo.get("photoId") or ""), str(photo.get("id") or ""), m.group(1) if (m := RE_KS_ID.search(urllib.parse.urlparse(target).path)) else "")
        dur = int(float(photo.get("duration") or 0) // 1000)
        atlas = dig(photo, "ext_params", "atlas") or {}
        cdn = first(*(atlas.get("cdn") or []), "tx2.a.kwimgs.com")
        images = [img_obj(f"https://{cdn}/{p.strip().lstrip('/')}", mhdr) for p in (atlas.get("list") or [])[:9] if isinstance(p, str) and p.strip()]
        vurl = "" if images else norm_https(first(photo.get("photoUrl"), ((photo.get("mainMvUrls") or [{}])[0] or {}).get("url")))
        video = vid_obj(vurl, mhdr, dur) if vurl else None
        if not caption and not video and not images:
            raise UnsupportedError("empty kuaishou content")
        cover = norm_https(first(photo.get("coverUrl"), photo.get("headUrl"), ((photo.get("coverUrls") or [{}])[0] or {}).get("url"))) or (images[0]["url"] if images else "")
        stats = fmt_stats(
            [(float(photo.get("viewCount") or 0), "播放"), (float(photo.get("likeCount") or 0), "赞")],
            f"图集 {len(images)}张" if images else (f"时长 {fmt_dur(dur)}" if dur else ""),
        )
        return make_result(
            "kuaishou", orig, canonical_url=f"https://www.kuaishou.com/short-video/{pid}" if pid else target,
            title=clip(caption, 60) or f"{author} 的快手作品", author=author, stats=stats, summary=clip(caption, 300),
            raw_text=f"Kuaishou {pid}\nAuthor: {author} | {stats}\n\n{caption}",
            cover_url=cover, cover_headers=mhdr, images=images, video=video, duration_sec=dur,
        )

    @classmethod
    def _find_ks_photo(cls, node: Any, depth: int = 0) -> dict[str, Any] | None:
        if depth > 6 or node is None:
            return None
        if isinstance(node, dict):
            if "caption" in node and any(k in node for k in ("mainMvUrls", "photoUrl", "ext_params")):
                return node
            return next((f for v in node.values() if (f := cls._find_ks_photo(v, depth + 1))), None)
        return next((f for v in node if (f := cls._find_ks_photo(v, depth + 1))), None) if isinstance(node, list) else None

    def _extract_netease(self, orig: str, target: str, timeout: float, proxy: str) -> dict[str, Any]:
        u = urllib.parse.urlparse(target)
        frag_id = (urllib.parse.parse_qs(u.fragment.split("?", 1)[-1]).get("id") or [""])[0] if "id=" in u.fragment else ""
        sid = first((urllib.parse.parse_qs(u.query).get("id") or [""])[0], m.group(1) if (m := RE_NETEASE_SONG.search(u.path)) else "", frag_id)
        if not sid.isdigit():
            raise UnsupportedError("netease song id not found")
        songs = fetch_json(f"{self.netease_api.rstrip('/')}/api/song/detail/?ids=[{sid}]", {"Referer": "https://music.163.com/"}, timeout, 1 << 20, proxy).get("songs") or []
        if not songs or not (songs[0].get("name") or "").strip():
            raise UnsupportedError("netease song not found")
        sg, alb = songs[0], songs[0].get("album") or {}
        author = " / ".join(a["name"].strip() for a in (sg.get("artists") or []) if (a.get("name") or "").strip())
        dur = int((sg.get("duration") or 0) // 1000)
        stats = fmt_stats([], f"专辑: {alb['name'].strip()}" if alb.get("name") else "", f"时长 {fmt_dur(dur)}" if dur else "")
        cover = norm_https(alb.get("picUrl", ""))
        return make_result(
            "netease", orig, canonical_url=f"https://music.163.com/song?id={sid}", title=sg["name"].strip(), author=author,
            stats=stats, summary=f"{sg['name'].strip()} - {author} ({stats})" if stats else f"{sg['name'].strip()} - {author}",
            raw_text=f"Netease Cloud Music Song {sid}\nTitle: {sg['name']}\nArtist: {author}\n{stats}",
            cover_url=cover, images=[img_obj(cover)] if cover else [], duration_sec=dur,
        )

    def _extract_twitter(self, orig: str, target: str, api_base: str, timeout: float, proxy: str) -> dict[str, Any]:
        if not (m := RE_TWEET.match(urllib.parse.urlparse(target).path)):
            raise UnsupportedError("invalid tweet url")
        user, tid = m.group(1), m.group(2)
        try:
            tw = fetch_json(f"{api_base.rstrip('/')}/{urllib.parse.quote(user)}/status/{urllib.parse.quote(tid)}", {"Accept": "application/json"}, timeout, 2 << 20, proxy).get("tweet")
            if not isinstance(tw, dict):
                raise UnsupportedError("empty fxtwitter response")
            return self._parse_fxtwitter(orig, user, tid, tw)
        except Exception as err:
            fb = self.twitter_fallback.rstrip("/")
            if fb and fb != api_base.rstrip("/"):
                try:
                    tw = fetch_json(f"{fb}/{urllib.parse.quote(user)}/status/{urllib.parse.quote(tid)}", {"Accept": "application/json"}, timeout, 2 << 20, proxy)
                    if (tw.get("text") or "").strip() or (tw.get("mediaURLs") or []):
                        sn = tw.get("user_screen_name") or user
                        author = f"{tw.get('user_name', '')} (@{sn})" if tw.get("user_name") else f"@{sn}"
                        imgs = [img_obj(mu) for mu in (tw.get("mediaURLs") or []) if ".mp4" not in mu.lower() and "video.twimg.com" not in mu.lower()]
                        vurl = next((mu for mu in (tw.get("mediaURLs") or []) if ".mp4" in mu.lower() or "video.twimg.com" in mu.lower()), "")
                        stats = f"♥{fmt_num(tw.get('likes', 0), False)} · RT {fmt_num(tw.get('retweets', 0), False)} · 💬{fmt_num(tw.get('replies', 0), False)}"
                        return make_result(
                            "twitter", orig, canonical_url=f"https://x.com/{sn}/status/{tid}", title=f"{author} 的推文", author=author,
                            published_at=tw.get("date") or "", stats=stats, summary=clip(collapse(tw.get("text", "")), 360),
                            raw_text=f"X/Twitter Post by {author}\nStats: {stats}\nDate: {tw.get('date', '')}\n\n{tw.get('text', '')}",
                            cover_url=imgs[0]["url"] if imgs else "", images=imgs, video=vid_obj(vurl) if vurl else None,
                        )
                except Exception:
                    pass
            raise err

    @staticmethod
    def _parse_fxtwitter(orig: str, user: str, tid: str, tw: dict[str, Any]) -> dict[str, Any]:
        au = tw.get("author") or {}
        sn = (au.get("screen_name") or "").strip()
        author = f"{au.get('name', '').strip()} (@{sn})" if au.get("name") and sn else (f"@{sn}" if sn else (au.get("name") or "").strip())
        text, art, quote, media = (tw.get("text") or "").strip(), tw.get("article"), tw.get("quote") or {}, tw.get("media") or {}
        images, seen, video, cover, dur = [], set(), None, "", 0

        def _add(raw: str, w: Any = 0, h: Any = 0) -> None:
            nonlocal cover
            if (u_s := norm_https(raw)) and u_s not in seen and len(images) < 9:
                seen.add(u_s)
                cover = cover or u_s
                images.append(img_obj(u_s, None, w, h))

        for ph in media.get("photos") or []:
            _add(ph.get("url", ""), ph.get("width"), ph.get("height"))
        if vids := media.get("videos") or []:
            v0 = vids[0]
            if v0.get("url"):
                dur = int(v0.get("duration") or 0)
                video = vid_obj(v0["url"].strip(), None, dur, v0.get("width"), v0.get("height"))
            cover = cover or norm_https(v0.get("thumbnail_url", ""))
        if not images:
            for ph in dig(quote, "media", "photos") or []:
                _add(ph.get("url", ""), ph.get("width"), ph.get("height"))
        art_title = ""
        if isinstance(art, dict) and (art.get("title") or art.get("preview_text") or dig(art, "content", "blocks")):
            art_title = collapse(art.get("title") or "")
            blocks = [b["text"].strip() for b in (dig(art, "content", "blocks") or []) if (b.get("text") or "").strip()]
            ab = "\n".join(blocks) or (art.get("preview_text") or "").strip()
            if ab:
                is_stub = not text or text.lower().startswith(("https://x.com/i/article/", "https://twitter.com/i/article/", "https://t.co/"))
                text = ab if is_stub else f"{text}\n\n{ab}"
            for me in ([art.get("cover_media")] if art.get("cover_media") else []) + (art.get("media_entities") or []):
                mi = (me or {}).get("media_info") or {}
                _add(first(mi.get("original_img_url"), mi.get("url")), mi.get("original_img_width"), mi.get("original_img_height"))
        if not text and not images and not video:
            raise UnsupportedError("empty tweet")
        qa, rep_t = quote.get("author") or {}, (quote.get("text") or "").strip()
        rep_a = (f"{qa.get('name', '')}(@{qa['screen_name']})" if qa.get("screen_name") else (qa.get("name") or "")) if rep_t else ""
        full = f"{text}\n[引用 {rep_a}]: {rep_t}".strip() if rep_t else text
        segs = [x for x in [
            "长文" if art_title else "",
            f"♥{fmt_num(tw['likes'], False)}" if tw.get("likes", 0) > 0 else "",
            f"RT {fmt_num(tw['retweets'], False)}" if tw.get("retweets", 0) > 0 else "",
            f"💬{fmt_num(tw['replies'], False)}" if tw.get("replies", 0) > 0 else "",
            f"{fmt_num(tw['views'], False)} views" if tw.get("views", 0) > 0 else "",
            f"附{len(images)}图" if images else "",
        ] if x]
        stats, title = " · ".join(segs), art_title or f"{author} 的推文"
        return make_result(
            "twitter", orig, canonical_url=f"https://x.com/{sn or user}/status/{tid}", title=title, author=author,
            published_at=tw.get("created_at") or "", stats=stats, summary=clip(collapse(full), 360),
            raw_text=f"X/Twitter Post by {author}\nTitle: {title}\nStats: {stats}\nDate: {tw.get('created_at', '')}\n\n{clip(full, 6500)}",
            cover_url=cover, images=images, video=video, duration_sec=dur, repost_author=rep_a, repost_text=collapse(rep_t),
        )

    # --- yt-dlp Fallback & Bounded Media ---

    def _extract_ytdlp(self, orig: str, target: str, plat: str, ck: str, timeout: float, proxy: str) -> dict[str, Any]:
        opts: dict[str, Any] = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True, "socket_timeout": timeout}
        if proxy:
            opts["proxy"] = proxy
        if ck:
            opts["http_headers"] = {"Cookie": ck}
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(target, download=False)
        if not isinstance(info, dict):
            raise UnsupportedError("yt_dlp returned no info")
        title, author = (info.get("title") or "").strip(), first(info.get("uploader"), info.get("channel"))
        desc, dur = collapse(info.get("description") or ""), int(info.get("duration") or 0)
        vurl = info.get("url") or next((f["url"] for f in reversed(info.get("formats") or []) if f.get("url") and f.get("vcodec") != "none"), "")
        ud = str(info.get("upload_date") or "")
        return make_result(
            plat, orig, canonical_url=info.get("webpage_url") or target, title=title, author=author,
            published_at=f"{ud[:4]}-{ud[4:6]}-{ud[6:8]}" if len(ud) == 8 else "", duration_sec=dur,
            summary=clip(desc or title, 300), raw_text=f"{plat} {title}\nAuthor: {author}\n\n{clip(desc, 6000)}",
            cover_url=norm_https(info.get("thumbnail") or ""),
            video=vid_obj(vurl, info.get("http_headers"), dur, info.get("width"), info.get("height")) if vurl else None,
        )

    def fetch_media(self, req: dict[str, Any]) -> tuple[bytes, str, str]:
        kind = (req.get("kind") or "video").strip().lower()
        max_b = int(req.get("max_bytes") or DEFAULT_MAX_MEDIA_BYTES)
        max_b = max_b if max_b > 0 else DEFAULT_MAX_MEDIA_BYTES
        proxy = (req.get("proxy_url") or "").strip()
        cookies = req.get("cookies") if isinstance(req.get("cookies"), dict) else {}
        bvid, cid, url = (req.get("bvid") or "").strip(), int(req.get("cid") or 0), (req.get("url") or "").strip()
        if bvid:
            return self._fetch_bili_media(kind, bvid, cid, max_b, cookies.get("bilibili", ""), proxy)
        if not url:
            raise UnsupportedError("missing url or bvid+cid")
        try:
            data, rh, _ = http_fetch(url, dict(req.get("headers") or {}), 45.0, max_b, proxy, binary=True)
            ct = rh.get("content-type", "").split(";")[0].strip().lower()
            out_ct = ct if ct.startswith(("video/", "audio/")) else ("audio/mp4" if kind == "audio" else "video/mp4")
            base = urllib.parse.urlparse(url).path.rsplit("/", 1)[-1]
            fname = re.sub(r"[^A-Za-z0-9._-]", "_", base)[:64] if "." in base else f"media.{'m4a' if kind == 'audio' else 'mp4'}"
            return data, out_ct, fname
        except MediaTooLargeError:
            raise
        except Exception as err:
            if yt_dlp is not None:
                return self._fetch_ytdlp_media(kind, url, max_b, proxy, cookies.get(detect_platform(url), ""))
            raise err

    def _fetch_bili_media(self, kind: str, bvid: str, cid: int, max_b: int, ck: str, proxy: str) -> tuple[bytes, str, str]:
        base_hdr = {"Referer": f"https://www.bilibili.com/video/{bvid}/", "Origin": "https://www.bilibili.com"} | ({"Cookie": ck.strip()} if ck.strip() else {})
        if cid <= 0:
            cid = int(dig(fetch_json(f"{self.bili_api}/x/web-interface/view?bvid={urllib.parse.quote(bvid)}", base_hdr, 8.0, 2 << 20, proxy), "data", "cid") or 0)
            if cid <= 0:
                raise UnsupportedError("bilibili cid not found")
        mk, gck = self._ensure_bili_session(base_hdr, 6.0, proxy)
        hdr = dict(base_hdr) | ({"Cookie": m} if (m := merge_bili_cookie(ck, gck)) else {})
        cdn_hdr = {"Referer": "https://www.bilibili.com/", "Origin": "https://www.bilibili.com", "User-Agent": BROWSER_UA}
        play = lambda p: f"{self.bili_api}/x/player/wbi/playurl?{sign_wbi_params(p, mk)}" if mk else f"{self.bili_api}/x/player/playurl?{urllib.parse.urlencode(p)}"

        if kind == "audio":
            j = fetch_json(play({"bvid": bvid, "cid": cid, "fnval": 16, "fnver": 0, "fourk": 0, "try_look": 1}), hdr, 12.0, 2 << 20, proxy)
            auds = dig(j, "data", "dash", "audio") or []
            if not auds:
                if yt_dlp is not None:
                    return self._fetch_ytdlp_media("audio", f"https://www.bilibili.com/video/{bvid}", max_b, proxy, ck)
                raise UpstreamError("no bilibili audio stream")
            auds.sort(key=lambda a: int(a.get("bandwidth") or (1 << 30)))
            cands = [x.strip() for x in [auds[0].get("baseUrl"), auds[0].get("base_url")] + (auds[0].get("backupUrl") or []) if isinstance(x, str) and x.strip()]
            last: Exception = UpstreamError("no audio url")
            for c in cands:
                try:
                    return http_fetch(c, cdn_hdr, 45.0, max_b, proxy, binary=True)[0], "audio/mp4", f"{bvid}.m4a"
                except MediaTooLargeError:
                    raise
                except Exception as exc:
                    last = exc
            raise last

        saw_large, seen, last = False, set(), UpstreamError("no bilibili mp4 stream")
        for plat, qn, hq in (("html5", 64, 1), ("html5", 32, 0), ("html5", 16, 0), ("pc", 32, 0), ("pc", 16, 0)):
            p = {"bvid": bvid, "cid": cid, "qn": qn, "fnval": 1, "fnver": 0, "fourk": 0, "platform": plat} | ({"high_quality": 1} if hq else {})
            try:
                durl = dig(fetch_json(play(p), hdr, 12.0, 1 << 20, proxy), "data", "durl") or []
            except Exception as exc:
                last = exc
                continue
            if not durl:
                continue
            if int(durl[0].get("size") or 0) > max_b:
                saw_large = True
                continue
            cands = [x.strip() for x in [durl[0].get("url")] + (durl[0].get("backup_url") or []) if isinstance(x, str) and x.strip()]
            if not cands or cands[0] in seen:
                continue
            seen.add(cands[0])
            for c in cands:
                try:
                    return http_fetch(c, cdn_hdr, 45.0, max_b, proxy, binary=True)[0], "video/mp4", f"{bvid}.mp4"
                except MediaTooLargeError:
                    saw_large = True
                    break
                except Exception as exc:
                    last = exc
        if saw_large:
            raise MediaTooLargeError("media exceeds max_bytes")
        if yt_dlp is not None:
            return self._fetch_ytdlp_media("video", f"https://www.bilibili.com/video/{bvid}", max_b, proxy, ck)
        raise last

    def _fetch_ytdlp_media(self, kind: str, url: str, max_b: int, proxy: str, ck: str) -> tuple[bytes, str, str]:
        fmt = "worstaudio[ext=m4a]/worstaudio/bestaudio" if kind == "audio" else "best[ext=mp4]/best"
        opts: dict[str, Any] = {"quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True, "format": fmt, "socket_timeout": 15}
        if proxy:
            opts["proxy"] = proxy
        if ck:
            opts["http_headers"] = {"Cookie": ck}
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
        if not isinstance(info, dict) or not info.get("url"):
            raise UpstreamError("yt_dlp resolved no media url")
        data = http_fetch(info["url"], dict(info.get("http_headers") or {}), 45.0, max_b, proxy, binary=True)[0]
        return data, ("audio/mp4" if kind == "audio" else "video/mp4"), f"media.{'m4a' if kind == 'audio' else 'mp4'}"


class SidecarHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, addr: tuple[str, int], extractor: Extractor | None = None, quiet: bool = False):
        self.extractor, self.quiet_logs = extractor or Extractor(), quiet
        super().__init__(addr, SidecarHandler)


class SidecarHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        if not getattr(self.server, "quiet_logs", False):
            super().log_message(fmt, *args)

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if urllib.parse.urlparse(self.path).path == "/healthz":
            self._send_json(200, {"ok": True, "yt_dlp": yt_dlp is not None})
        else:
            self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        try:
            cl = int(self.headers.get("Content-Length") or "0")
            req = json.loads(self.rfile.read(cl)) if 0 < cl <= (1 << 20) else None
        except Exception:
            req = None
        if not isinstance(req, dict):
            return self._send_json(400, {"error": "invalid json body"})
        ext: Extractor = self.server.extractor  # type: ignore[attr-defined]
        if path == "/extract":
            try:
                self._send_json(200, ext.extract(req))
            except UnsupportedError as exc:
                self._send_json(422, {"error": str(exc), "unsupported": True})
            except Exception as exc:
                self._send_json(502, {"error": str(exc)})
        elif path == "/media":
            try:
                data, ct, fname = ext.fetch_media(req)
                self.send_response(200)
                self.send_header("Content-Type", ct)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("X-Filename", fname)
                self.end_headers()
                self.wfile.write(data)
            except MediaTooLargeError:
                self._send_json(413, {"error": "media exceeds max_bytes"})
            except UnsupportedError as exc:
                self._send_json(422, {"error": str(exc), "unsupported": True})
            except Exception as exc:
                self._send_json(502, {"error": str(exc)})
        else:
            self._send_json(404, {"error": "not found"})


def main() -> None:
    srv = SidecarHTTPServer((os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "6186"))))
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
