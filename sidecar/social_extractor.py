#!/usr/bin/env python3
"""Lightweight HTTP sidecar for social media extraction and bounded media fetch."""
from __future__ import annotations

import base64, concurrent.futures as cf, hashlib, html, http.client, http.server, io, ipaddress, json, math, os, re, shutil, signal, socket, ssl, subprocess, sys, tempfile, threading, time, zlib
import urllib.error, urllib.parse as up, urllib.request as ur
from datetime import datetime
from html.parser import HTMLParser
from typing import Any

try:
    import urllib3  # type: ignore
except ImportError:
    urllib3 = None  # type: ignore

try:
    import yt_dlp  # type: ignore
except ImportError:
    yt_dlp = None

try:
    from PIL import Image, ImageDraw, ImageFont  # type: ignore
    Image.MAX_IMAGE_PIXELS = 20_000_000
except ImportError:
    Image = ImageDraw = ImageFont = None  # type: ignore

FFMPEG_BIN = shutil.which("ffmpeg") or ""
FFPROBE_BIN = shutil.which("ffprobe") or ""
MAX_UPLOAD_BYTES = 50 << 20
MAX_ANIMATED_BYTES = 16 << 20
ALLOW_PRIVATE_NET = os.environ.get("SIDECAR_ALLOW_PRIVATE", "") == "1"
_MEDIA_SEM = threading.Semaphore(2)
_REQ_SEM = threading.Semaphore(24)
_WORKERS = cf.ThreadPoolExecutor(max_workers=12)
_SESSION_WORKERS = cf.ThreadPoolExecutor(max_workers=4)
_SSL_CTX = ssl.create_default_context()
_POOL_LOCK = threading.Lock()
_HTTP_POOLS: dict[str, Any] = {}
_OPENERS: dict[tuple[str, bool], ur.OpenerDirector] = {}

BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
MOBILE_UA = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Mobile/15E148 Safari/604.1"
BOT_UA = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
BILI_REF = {"Referer": "https://www.bilibili.com/"}
DEFAULT_MAX_MEDIA_BYTES, LOOPBACK = 20 << 20, {"127.0.0.1", "localhost", "::1"}
WBI_MIXIN_TAB = (46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13)
SHORTENERS = {"b23.tv", "bili2233.cn", "v.douyin.com", "xhslink.com", "xhslink.cn", "v.kuaishou.com", "surl.amap.com", "maps.app.goo.gl", "vm.tiktok.com", "vt.tiktok.com", "t.cn", "163cn.tv"}
LOW_REPLIES = {"第一", "沙发", "前排", "热乎", "热乎的", "打卡", "来了", "围观", "好耶", "666", "草", "哈哈", "哈哈哈"}
BLOCKED_TITLES = ("登录", "验证码", "安全验证", "访问受限", "just a moment", "attention required", "access denied", "page not found", "404")
PLATFORM_HOSTS = (
    ("bilibili", ("b23.tv", "bili2233.cn", "bilibili.com")), ("douyin", ("douyin.com", "iesdouyin.com")),
    ("xiaohongshu", ("xhslink.com", "xhslink.cn", "xiaohongshu.com")), ("weibo", ("weibo.com", "weibo.cn")),
    ("kuaishou", ("kuaishou.com", "chenzhongtech.com")), ("netease", ("music.163.com",)),
    ("twitter", ("x.com", "twitter.com", "fxtwitter.com", "vxtwitter.com", "fixupx.com")),
    ("youtube", ("youtube.com", "youtu.be")), ("tiktok", ("tiktok.com",)),
    ("amap", ("surl.amap.com", "uri.amap.com", "ditu.amap.com", "amap.com")),
    ("google_maps", ("maps.app.goo.gl", "goo.gl", "google.com")),
    ("travel_guide", ("mafengwo.cn", "ctrip.com", "trip.com", "dianping.com", "tabelog.com", "booking.com", "agoda.com")),
)
RE_BVID, RE_TS_LINE = re.compile(r"BV[0-9A-Za-z]{10}"), re.compile(r"\[(\d{1,2}):(\d{2})(?::(\d{2}))?\]")
RE_EMOTE, RE_XHS_TOPIC = re.compile(r"\[[^\[\]]{1,12}\]"), re.compile(r"\[话题\]#?")
RE_JS_UNDEF = re.compile(r'"(?:\\.|[^"\\])*"|(?<![\w$])undefined(?![\w$])')
RE_BR, RE_TAGS = re.compile(r"(?i)<br\s*/?>"), re.compile(r"<[^>]+>")
_RESULT_DEFAULTS: dict[str, Any] = {
    "platform": "", "url": "", "canonical_url": "", "title": "", "author": "", "summary": "", "raw_text": "",
    "stats": "", "published_at": "", "duration_sec": 0, "cover_url": "", "cover_headers": {}, "images": [],
    "video": None, "audio": None, "bvid": "", "cid": 0, "has_subtitles": False, "repost_author": "",
    "repost_text": "", "ai_summary": "", "pinned_comment": "", "top_comments": "", "argue_msg": "",
}

class UnsupportedError(Exception): pass
class SSRFBlockedError(UnsupportedError): pass
class UpstreamError(Exception): pass
class MediaTooLargeError(Exception): pass
class _NoRedirect(ur.HTTPRedirectHandler):
    def redirect_request(self, *_: Any) -> None: return None

class _BodyHTML(HTMLParser):
    SKIP = {"script", "style", "noscript", "svg", "nav", "footer"}
    def __init__(self, ids: set[str], cls: set[str]):
        super().__init__(convert_charrefs=True); self.out, self._skip, self._hit, self._ids, self._cls = [], 0, 0, ids, cls
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        t, a = tag.lower(), {k.lower(): (v or "") for k, v in attrs}
        if t in self.SKIP: self._skip += 1
        elif self._hit: self._hit += 1
        elif a.get("id", "") in self._ids or (set(a.get("class", "").split()) & self._cls): self._hit = 1
    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in self.SKIP and self._skip: self._skip -= 1
        elif self._hit: self._hit -= 1
    def handle_data(self, data: str) -> None:
        if self._hit and not self._skip: self.out.append(data)
def parse_html(s: str, ids: set[str] | None = None, cls: set[str] | None = None) -> tuple[dict[str, str], str, str]:
    meta: dict[str, str] = {}
    head_end = s.lower().find("</head>")
    head_s = s[: head_end + 7] if head_end >= 0 else s[:65536]
    for tag in re.findall(r"(?is)<meta\b([^>]+)>", head_s):
        a = {k.lower(): html.unescape(v or w or "") for k, v, w in re.findall(r'([a-zA-Z0-9_:-]+)\s*=\s*(?:"([^"]*)"|\'([^\']*)\')', tag)}
        if (k := (a.get("property") or a.get("name") or "").strip().lower()) and (v := a.get("content", "").strip()): meta.setdefault(k, v)
    title = collapse(html.unescape(m.group(1))) if (m := re.search(r"(?is)<title[^>]*>(.*?)</title>", head_s)) else ""
    if not ids and not cls: return meta, title, ""
    p = _BodyHTML(ids or set(), cls or set()); p.feed(s)
    return meta, title, collapse(" ".join(p.out))
def dig(obj: Any, *keys: str, default: Any = None) -> Any:
    for k in keys:
        if not isinstance(obj, dict) or (obj := obj.get(k)) is None: return default
    return obj

def collapse(s: str) -> str: return " ".join((s or "").replace("图片加载中", " ").split())
def clip(s: str, n: int) -> str: return s if len(s := (s or "").strip()) <= n else s[: max(0, n - 1)].rstrip() + "…"
def first(*vals: Any) -> str: return next((v.strip() for v in vals if isinstance(v, str) and v.strip()), "")
def strip_html(raw: str) -> str: return html.unescape(RE_TAGS.sub("", RE_BR.sub("\n", raw))).strip() if raw and raw.strip() else ""
def raw_doc(*lines: str) -> str: return "\n".join(x for x in lines if x).strip()
def img_obj(url: str, hdrs: dict[str, str] | None = None, w: Any = 0, h: Any = 0) -> dict[str, Any]: return {"url": url, "width": int(w or 0), "height": int(h or 0), "headers": dict(hdrs or {})}
def vid_obj(url: str, hdrs: dict[str, str] | None = None, dur: Any = 0, w: Any = 0, h: Any = 0) -> dict[str, Any]: return {"url": url, "duration_sec": int(dur or 0), "width": int(w or 0), "height": int(h or 0), "headers": dict(hdrs or {})}
def replace_js_undefined(s: str) -> str: return RE_JS_UNDEF.sub(lambda m: m.group(0) if m.group(0)[0] == '"' else "null", s) if "undefined" in s else s
def derive_wbi_mixin_key(ik: str, sk: str) -> str: return "".join((ik + sk)[i] for i in WBI_MIXIN_TAB if i < len(ik) + len(sk))
def extract_wbi_stem(u: str) -> str: return (up.urlparse((u or "").strip()).path or u).rsplit("/", 1)[-1].rsplit(".", 1)[0].strip()
def ts_date(ts: Any) -> str: return datetime.fromtimestamp(n // 1000 if n > 1e12 else n).strftime("%Y-%m-%d") if (n := int(ts or 0)) > 0 else ""
def fmt_dur(sec: int) -> str: h, r = divmod(max(0, int(sec or 0)), 3600); return f"{h}:{r // 60:02d}:{r % 60:02d}" if h else f"{r // 60:02d}:{r % 60:02d}"
def merge_bili_cookie(uc: str, gc: str) -> str: uc, gc = (uc or "").strip(), (gc or "").strip(); return (uc or gc) if (not uc or not gc or "buvid3=" in uc.lower()) else f"{uc.rstrip('; ')}; {gc}"
def detect_platform(raw_url: str) -> str: h = (up.urlparse(raw_url).hostname or "").lower(); return next((p for p, ds in PLATFORM_HOSTS if any(h == d or h.endswith("." + d) for d in ds)), "")
def fmt_num(n: int, cn: bool = True) -> str: n = int(n or 0); return (f"{n/1e8:.1f}亿" if n >= 1e8 else f"{n/1e4:.1f}万" if n >= 1e4 else str(n)) if cn else (f"{n/1e6:.1f}M" if n >= 1e6 else f"{n/1e3:.1f}k" if n >= 1e3 else str(n))
def pick_img(urls: list[str]) -> str: normed = [u for r in (urls or []) if (u := norm_https(r))]; return next((u for u in normed if ".heic" not in u.lower() and any(e in u.lower() for e in (".jpg", ".jpeg", ".png", ".webp"))), normed[0] if normed else "")

def collect_imgs(items: Any, fn: Any, hdr: dict[str, str] | None = None, bili: bool = False) -> list[dict[str, Any]]:
    out, seen = [], set()
    for x in items or []:
        u, w, h = fn(x)
        if (us := norm_https(u, bili)) and us not in seen and len(out) < 9: seen.add(us); out.append(img_obj(us, hdr, w, h))
    return out
def fmt_stats(counts: list[tuple[Any, str]], *prefix: str, cn: bool = True) -> str:
    segs = [p for p in prefix if p]
    for val, suf in counts:
        if isinstance(val, (int, float)) and val > 0: segs.append(f"{fmt_num(int(val), cn)}{suf}")
        elif isinstance(val, str) and (s := val.strip()) and s != "0": segs.append((fmt_num(int(s), cn) if s.isdigit() else s) + suf)
    return " · ".join(segs)
def norm_https(raw: str, bili_only: bool = False) -> str:
    s = (raw or "").strip()
    if s.startswith("//"): return "https:" + s
    return "https://" + s[7:] if s.startswith("http://") and (h := (up.urlparse(s).hostname or "").lower()) not in LOOPBACK and (not bili_only or h.endswith((".hdslb.com", ".bilibili.com"))) else s
def extract_js_json(html_str: str, marker: str) -> dict[str, Any] | None:
    if (i := html_str.find(marker)) < 0 or (eq := html_str.find("=", i + len(marker), i + len(marker) + 36)) < 0 or (st := html_str.find("{", eq + 1, eq + 68)) < 0: return None
    end = html_str.find("</script", st)
    try: obj, _ = json.JSONDecoder().raw_decode(replace_js_undefined(html_str[st:] if end < 0 else html_str[st:end])); return obj if isinstance(obj, dict) else None
    except Exception: return None
def sign_wbi_params(params: dict[str, Any], mixin_key: str, now_ts: int | None = None) -> str:
    if not mixin_key: return up.urlencode(params)
    cleaned = {k: re.sub(r"[!'()*]", "", str(v)) for k, v in params.items() if v is not None} | {"wts": str(int(time.time() if now_ts is None else now_ts))}
    q = "&".join(f"{up.quote(k, safe='-_.~')}={up.quote(cleaned[k], safe='-_.~')}" for k in sorted(cleaned))
    return f"{q}&w_rid={hashlib.md5((q + mixin_key).encode()).hexdigest()}"
def make_result(platform: str, url: str, **kw: Any) -> dict[str, Any]:
    res = _RESULT_DEFAULTS | {"platform": platform, "url": url, "canonical_url": url, "cover_headers": {}, "images": []} | {k: v for k, v in kw.items() if k in _RESULT_DEFAULTS and v is not None}
    res["canonical_url"], res["duration_sec"], res["cid"], res["has_subtitles"] = res["canonical_url"] or url, int(res["duration_sec"] or 0), int(res["cid"] or 0), bool(res["has_subtitles"])
    return res
_FAKE_IP_NET = ipaddress.ip_network("198.18.0.0/15")
_LOCAL_DOMAIN_SUFFIXES = (".local", ".localhost", ".internal", ".lan", ".home", ".arpa", ".lzcapp")
_RE_PUBLIC_TLD = re.compile(r"^(?:[a-z]{2,}|xn--[a-z0-9-]+)$")
_SENSITIVE_REDIRECT_HDRS = {"cookie", "authorization", "proxy-authorization"}
_INTERNAL_HDRS = {"x-sidecar-fetch"}
_NON_MEDIA_CT_PREFIXES = (
    "text/", "application/xhtml", "application/json", "application/xml",
    "application/vnd.apple.mpegurl", "application/x-mpegurl", "audio/mpegurl", "audio/x-mpegurl",
    "application/dash+xml",
)

def _is_non_media_ct(ct: str) -> bool:
    low = (ct or "").split(";", 1)[0].strip().lower()
    return any(low.startswith(p) for p in _NON_MEDIA_CT_PREFIXES)

def _looks_like_non_media_bytes(head: bytes) -> bool:
    if not head:
        return True
    s = head[:512].lstrip().lower()
    return s.startswith((b"#extm3u", b"<!doctype", b"<html", b"<?xml", b"<mpd", b'{"'))

def _strip_internal_hdrs(hdrs: dict[str, str] | None) -> dict[str, str]:
    if not hdrs:
        return {}
    return {k: v for k, v in hdrs.items() if k.lower() not in _INTERNAL_HDRS}

def _has_sidecar_fetch_hint(hdrs: dict[str, str] | None, url: str = "") -> bool:
    if hdrs and any(k.lower() == "x-sidecar-fetch" and str(v).strip() == "1" for k, v in hdrs.items()):
        return True
    low_path = (up.urlparse(url).path or "").lower()
    return low_path.endswith((".m3u8", ".mpd"))

def _url_origin(raw_url: str) -> tuple[str, str, int]:
    u = up.urlparse(raw_url)
    scheme = (u.scheme or "").lower()
    host = (u.hostname or "").lower()
    port = u.port or (443 if scheme == "https" else 80 if scheme == "http" else 0)
    return scheme, host, port

def _redirect_headers(hdrs: dict[str, str], prev_url: str, next_url: str) -> dict[str, str]:
    if _url_origin(prev_url) == _url_origin(next_url):
        return hdrs
    return {k: v for k, v in hdrs.items() if k.lower() not in _SENSITIVE_REDIRECT_HDRS}

def _parse_ip_literal(host: str) -> str | None:
    h = (host or "").strip().strip("[]").lower()
    if not h:
        return None
    try:
        return str(ipaddress.ip_address(h))
    except ValueError:
        pass
    try:
        return str(ipaddress.IPv4Address(socket.inet_aton(h)))
    except OSError:
        return None

def _is_public_domain_for_fake_ip(host: str) -> bool:
    h = (host or "").strip().lower().rstrip(".")
    if not h or "." not in h or ".." in h or h.startswith(".") or h in LOOPBACK:
        return False
    if any(h.endswith(suf) for suf in _LOCAL_DOMAIN_SUFFIXES):
        return False
    if _parse_ip_literal(h) is not None:
        return False
    tld = h.rsplit(".", 1)[-1]
    return bool(_RE_PUBLIC_TLD.match(tld))

def _is_blocked_ip(ip_str: str, allow_fake_ip: bool = False) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    if allow_fake_ip and isinstance(ip, ipaddress.IPv4Address) and ip in _FAKE_IP_NET:
        return False
    return (
        ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
        or ip.is_reserved or ip.is_unspecified
        or (isinstance(ip, ipaddress.IPv4Address) and ip in ipaddress.ip_network("100.64.0.0/10"))
        or (isinstance(ip, ipaddress.IPv4Address) and ip in _FAKE_IP_NET)
        or (isinstance(ip, ipaddress.IPv6Address) and (ip in ipaddress.ip_network("64:ff9b::/96") or ip in ipaddress.ip_network("2002::/16")))
    )

def _safe_create_connection(
    address: tuple[str, int],
    timeout: Any = socket._GLOBAL_DEFAULT_TIMEOUT,
    source_address: tuple[str, int] | None = None,
    socket_options: Any = None,
) -> socket.socket:
    host, port = address
    host_s = (host or "").strip().strip("[]").lower()
    if not ALLOW_PRIVATE_NET:
        if host_s in LOOPBACK or any(host_s.endswith(suf) for suf in _LOCAL_DOMAIN_SUFFIXES):
            raise SSRFBlockedError(f"blocked private host: {host_s}")
        ip_lit = _parse_ip_literal(host_s)
        if ip_lit is not None and _is_blocked_ip(ip_lit, allow_fake_ip=False):
            raise SSRFBlockedError(f"blocked private IP: {host_s}")
    allow_fake = False if ALLOW_PRIVATE_NET else _is_public_domain_for_fake_ip(host_s)
    infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    if not infos:
        raise OSError(f"getaddrinfo returns an empty list for {host}")
    if not ALLOW_PRIVATE_NET:
        for _, _, _, _, sa in infos:
            if _is_blocked_ip(sa[0], allow_fake_ip=allow_fake):
                raise SSRFBlockedError(f"blocked private destination IP {sa[0]} for {host_s}")
    eff_to = float(timeout) if isinstance(timeout, (int, float)) and math.isfinite(timeout) and timeout > 0 else None
    conn_to = min(eff_to, 8.0) if eff_to is not None else None
    err: Exception | None = None
    for af, socktype, proto, _, sa in infos:
        sock = None
        try:
            sock = socket.socket(af, socktype, proto)
            if socket_options and urllib3 is not None:
                urllib3.util.connection._set_socket_options(sock, socket_options)
            if conn_to is not None:
                sock.settimeout(conn_to)
            if source_address:
                sock.bind(source_address)
            sock.connect(sa)
            if eff_to is not None and eff_to != conn_to:
                sock.settimeout(eff_to)
            return sock
        except OSError as exc:
            err = exc
            if sock is not None:
                sock.close()
    if err is not None:
        raise err
    raise OSError(f"failed to connect to {host}:{port}")

if urllib3 is not None:
    class _SafeHTTPConnection(urllib3.connection.HTTPConnection):
        def _new_conn(self) -> socket.socket:
            dns_host = getattr(self, "_dns_host", self.host)
            try:
                sock = _safe_create_connection(
                    (dns_host, self.port),
                    timeout=self.timeout,
                    source_address=self.source_address,
                    socket_options=self.socket_options,
                )
            except SSRFBlockedError:
                raise
            except socket.gaierror as exc:
                nr_cls = getattr(urllib3.exceptions, "NameResolutionError", None)
                if nr_cls is not None:
                    raise nr_cls(self.host, self, exc) from exc
                raise urllib3.exceptions.NewConnectionError(
                    self, f"Failed to resolve {self.host}: {exc}"
                ) from exc
            except socket.timeout as exc:
                raise urllib3.exceptions.ConnectTimeoutError(
                    self, f"Connection to {self.host} timed out. (connect timeout={self.timeout})"
                ) from exc
            except OSError as exc:
                raise urllib3.exceptions.NewConnectionError(
                    self, f"Failed to establish a new connection: {exc}"
                ) from exc
            return sock

    class _SafeHTTPSConnection(_SafeHTTPConnection, urllib3.connection.HTTPSConnection):
        pass

    class _SafeHTTPConnectionPool(urllib3.connectionpool.HTTPConnectionPool):
        ConnectionCls = _SafeHTTPConnection

    class _SafeHTTPSConnectionPool(urllib3.connectionpool.HTTPSConnectionPool):
        ConnectionCls = _SafeHTTPSConnection

class _SafeStdHTTPConnection(http.client.HTTPConnection):
    def connect(self) -> None:
        self.sock = _safe_create_connection((self.host, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            self._tunnel()

class _SafeStdHTTPSConnection(http.client.HTTPSConnection):
    def connect(self) -> None:
        raw_sock = _safe_create_connection((self.host, self.port), self.timeout, self.source_address)
        if self._tunnel_host:
            self.sock = raw_sock
            self._tunnel()
            server_hostname = self._tunnel_host
        else:
            server_hostname = self.host
        self.sock = self._context.wrap_socket(raw_sock, server_hostname=server_hostname)

class _SafeHTTPHandler(ur.HTTPHandler):
    def http_open(self, req: ur.Request) -> Any:
        return self.do_open(_SafeStdHTTPConnection, req)

class _SafeHTTPSHandler(ur.HTTPSHandler):
    def https_open(self, req: ur.Request) -> Any:
        # Python 3.12 removed HTTPSHandler._check_hostname and HTTPSConnection(check_hostname=...).
        # Hostname verification is governed by self._context.check_hostname (enabled on _SSL_CTX).
        return self.do_open(_SafeStdHTTPSConnection, req, context=self._context)

_YTDLP_SSRF_GUARD = threading.local()
_ORIG_SOCKET_CREATE_CONN = socket.create_connection
_ORIG_URLLIB3_CREATE_CONN = urllib3.util.connection.create_connection if urllib3 is not None else None
_ORIG_URLLIB_REDIRECT_REQ = ur.HTTPRedirectHandler.redirect_request
_YTDLP_HOOK_LOCK = threading.Lock()
_YTDLP_HOOK_INSTALLED = False

def _guarded_socket_create_connection(address: Any, timeout: Any = socket._GLOBAL_DEFAULT_TIMEOUT, source_address: Any = None, *args: Any, **kwargs: Any) -> socket.socket:
    if getattr(_YTDLP_SSRF_GUARD, "active", False):
        return _safe_create_connection(address, timeout=timeout, source_address=source_address)
    return _ORIG_SOCKET_CREATE_CONN(address, timeout, source_address, *args, **kwargs)

def _guarded_urllib3_create_connection(address: Any, timeout: Any = socket._GLOBAL_DEFAULT_TIMEOUT, source_address: Any = None, socket_options: Any = None, *args: Any, **kwargs: Any) -> socket.socket:
    if getattr(_YTDLP_SSRF_GUARD, "active", False):
        return _safe_create_connection(address, timeout=timeout, source_address=source_address, socket_options=socket_options)
    return _ORIG_URLLIB3_CREATE_CONN(address, timeout=timeout, source_address=source_address, socket_options=socket_options, *args, **kwargs)

def _guarded_urllib_redirect_request(self: Any, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
    if getattr(_YTDLP_SSRF_GUARD, "check_redirect", False) and newurl:
        validate_public_url(newurl, via_proxy=bool(getattr(_YTDLP_SSRF_GUARD, "via_proxy", False)))
    return _ORIG_URLLIB_REDIRECT_REQ(self, req, fp, code, msg, headers, newurl)

def _install_ytdlp_ssrf_hooks() -> None:
    global _YTDLP_HOOK_INSTALLED
    if _YTDLP_HOOK_INSTALLED:
        return
    with _YTDLP_HOOK_LOCK:
        if _YTDLP_HOOK_INSTALLED:
            return
        socket.create_connection = _guarded_socket_create_connection  # type: ignore[assignment]
        if urllib3 is not None and _ORIG_URLLIB3_CREATE_CONN is not None:
            urllib3.util.connection.create_connection = _guarded_urllib3_create_connection  # type: ignore[assignment]
        ur.HTTPRedirectHandler.redirect_request = _guarded_urllib_redirect_request  # type: ignore[method-assign]
        try:
            import requests.sessions  # type: ignore
            orig_resolve = requests.sessions.SessionRedirectMixin.resolve_redirects
            def _guarded_resolve_redirects(self: Any, resp: Any, req: Any, *args: Any, **kwargs: Any) -> Any:
                if getattr(_YTDLP_SSRF_GUARD, "check_redirect", False):
                    loc = resp.headers.get("location") if getattr(resp, "headers", None) else None
                    if loc:
                        base_url = getattr(resp, "url", "") or getattr(req, "url", "")
                        next_url = up.urljoin(base_url, loc)
                        validate_public_url(next_url, via_proxy=bool(getattr(_YTDLP_SSRF_GUARD, "via_proxy", False)))
                return orig_resolve(self, resp, req, *args, **kwargs)
            requests.sessions.SessionRedirectMixin.resolve_redirects = _guarded_resolve_redirects  # type: ignore[method-assign]
        except Exception:
            pass
        _YTDLP_HOOK_INSTALLED = True

def _get_pool(url: str, proxy: str) -> Any:
    eff_proxy = proxy if proxy and (up.urlparse(url).hostname or "").lower() not in LOOPBACK else ""
    if eff_proxy and eff_proxy.lower().startswith("socks"):
        if urllib3 is None:
            raise UpstreamError("socks proxy requires PySocks")
        try:
            from urllib3.contrib.socks import SOCKSProxyManager  # type: ignore
        except Exception as exc:
            raise UpstreamError("socks proxy requires PySocks") from exc
        with _POOL_LOCK:
            pool = _HTTP_POOLS.get(eff_proxy)
            if pool is not None:
                return pool
            if len(_HTTP_POOLS) >= 8:
                for old in _HTTP_POOLS.values():
                    try: old.clear()
                    except Exception: pass
                _HTTP_POOLS.clear()
            pool = SOCKSProxyManager(eff_proxy, num_pools=16, maxsize=8, ssl_context=_SSL_CTX)
            _HTTP_POOLS[eff_proxy] = pool
            return pool
    if urllib3 is None:
        return None
    with _POOL_LOCK:
        pool = _HTTP_POOLS.get(eff_proxy)
        if pool is not None:
            return pool
        if len(_HTTP_POOLS) >= 8:
            for old in _HTTP_POOLS.values():
                try: old.clear()
                except Exception: pass
            _HTTP_POOLS.clear()
        if eff_proxy:
            pool = urllib3.ProxyManager(eff_proxy, num_pools=16, maxsize=8, ssl_context=_SSL_CTX)
        else:
            pool = urllib3.PoolManager(num_pools=16, maxsize=8, ssl_context=_SSL_CTX)
            pool.pool_classes_by_scheme = {"http": _SafeHTTPConnectionPool, "https": _SafeHTTPSConnectionPool}
        _HTTP_POOLS[eff_proxy] = pool
        return pool
def _opener(url: str, proxy: str, follow: bool = True) -> ur.OpenerDirector:
    eff_proxy = proxy if proxy and (up.urlparse(url).hostname or "").lower() not in LOOPBACK else ""
    if eff_proxy and eff_proxy.lower().startswith("socks"):
        raise UpstreamError("socks proxy requires PySocks")
    key = (eff_proxy, follow)
    with _POOL_LOCK:
        op = _OPENERS.get(key)
        if op is not None:
            return op
        if len(_OPENERS) >= 16:
            _OPENERS.clear()
        handlers: list[Any] = [
            ur.ProxyHandler({"http": eff_proxy, "https": eff_proxy} if eff_proxy else {}),
            ur.HTTPSHandler(context=_SSL_CTX) if eff_proxy else _SafeHTTPSHandler(context=_SSL_CTX),
        ]
        if not eff_proxy:
            handlers.append(_SafeHTTPHandler())
        if not follow:
            handlers.append(_NoRedirect())
        op = ur.build_opener(*handlers)
        _OPENERS[key] = op
        return op

_OVERSEAS_SUFFIXES = (
    "youtube.com", "youtu.be", "ytimg.com", "googlevideo.com",
    "twitter.com", "x.com", "twimg.com", "t.co", "fxtwitter.com", "vxtwitter.com",
    "tiktok.com", "tiktokcdn.com", "tiktokv.com",
    "reddit.com", "redd.it", "redditmedia.com",
    "instagram.com", "cdninstagram.com", "fbcdn.net", "threads.net",
    "vimeo.com", "vimeocdn.com", "telegram.org", "t.me",
    "github.com", "githubusercontent.com",
)

def _is_overseas_host(host: str) -> bool:
    h = (host or "").strip().lower().rstrip(".")
    return any(h == s or h.endswith("." + s) for s in _OVERSEAS_SUFFIXES)

def validate_public_url(raw_url: str, via_proxy: bool = False) -> None:
    u = up.urlparse((raw_url or "").strip())
    if u.scheme.lower() not in {"http", "https"} or not u.hostname:
        raise SSRFBlockedError("invalid url scheme or host")
    if ALLOW_PRIVATE_NET:
        return
    host = u.hostname.strip().lower()
    if host in LOOPBACK or any(host.endswith(suf) for suf in _LOCAL_DOMAIN_SUFFIXES):
        raise SSRFBlockedError(f"blocked private host: {host}")
    ip_lit = _parse_ip_literal(host)
    if ip_lit is not None:
        if _is_blocked_ip(ip_lit, allow_fake_ip=False):
            raise SSRFBlockedError(f"blocked private IP: {host}")
        return
    if via_proxy and _is_overseas_host(host):
        return
    try:
        infos = socket.getaddrinfo(host, u.port or (443 if u.scheme == "https" else 80), type=socket.SOCK_STREAM)
    except OSError as exc:
        raise UpstreamError(f"dns resolve failed for {host}: {exc}") from exc
    if not infos:
        raise SSRFBlockedError(f"unresolved host: {host}")
    allow_fake = _is_public_domain_for_fake_ip(host)
    for _, _, _, _, sockaddr in infos:
        if _is_blocked_ip(sockaddr[0], allow_fake_ip=allow_fake):
            raise SSRFBlockedError(f"blocked private destination IP for {host}")

def _bounded_decompress(data: bytes, enc: str, max_bytes: int) -> bytes:
    wbits = (16 + zlib.MAX_WBITS) if enc == "gzip" else zlib.MAX_WBITS
    dec = zlib.decompressobj(wbits)
    out = dec.decompress(data, max_bytes + 1)
    if len(out) > max_bytes or dec.unconsumed_tail:
        raise MediaTooLargeError("decompressed payload exceeds max_bytes")
    out += dec.flush()
    if len(out) > max_bytes:
        raise MediaTooLargeError("decompressed payload exceeds max_bytes")
    return out

def http_fetch(url: str, headers: dict[str, str] | None = None, timeout: float = 12.0, max_bytes: int = 4 << 20, proxy_url: str = "", binary: bool = False, out_path: str = "") -> tuple[bytes, dict[str, str], int]:
    hdrs = {"User-Agent": BROWSER_UA, "Accept-Language": "zh-CN,zh;q=0.9"} | ({} if binary else {"Accept-Encoding": "gzip, deflate"})
    for k, v in (headers or {}).items():
        if v is not None:
            for ek in [ek for ek in hdrs if ek.lower() == k.lower()]: hdrs.pop(ek)
            hdrs[k] = v
    cur_url = url
    for _hop in range(6):
        validate_public_url(cur_url, via_proxy=bool(proxy_url))
        pool = _get_pool(cur_url, proxy_url)
        if pool is not None:
            resp = None
            try:
                resp = pool.request("GET", cur_url, headers=hdrs, preload_content=False, decode_content=False, timeout=urllib3.Timeout(connect=min(timeout, 8.0), read=timeout), retries=False, redirect=False)
                if resp.status in (301, 302, 303, 307, 308):
                    loc = resp.headers.get("Location") or resp.headers.get("location")
                    if not loc:
                        raise UpstreamError(f"HTTP {resp.status} missing Location")
                    next_url = up.urljoin(cur_url, loc)
                    hdrs = _redirect_headers(hdrs, cur_url, next_url)
                    cur_url = next_url
                    continue
                if resp.status >= 400:
                    raise UpstreamError(f"HTTP {resp.status} for {cur_url}")
                rh = {k.lower(): v for k, v in resp.headers.items()}
                if (cl := rh.get("content-length", "").strip()).isdigit() and int(cl) > max_bytes:
                    raise MediaTooLargeError("media exceeds max_bytes")
                if out_path:
                    written = 0
                    with open(out_path, "wb") as wf:
                        for chunk in resp.stream(65536, decode_content=False):
                            written += len(chunk)
                            if written > max_bytes:
                                raise MediaTooLargeError("media exceeds max_bytes")
                            wf.write(chunk)
                    return b"", rh, resp.status
                buf = bytearray()
                for chunk in resp.stream(65536, decode_content=False):
                    buf.extend(chunk)
                    if len(buf) > max_bytes:
                        raise MediaTooLargeError("media exceeds max_bytes")
                data, enc = bytes(buf), rh.get("content-encoding", "").lower()
                if data and not binary and enc in {"gzip", "deflate"}:
                    data = _bounded_decompress(data, enc, max_bytes)
                if len(data) > max_bytes:
                    raise MediaTooLargeError("media exceeds max_bytes")
                return data, rh, resp.status
            except (MediaTooLargeError, UpstreamError, UnsupportedError):
                raise
            except Exception as exc:
                raise UpstreamError(str(exc)) from exc
            finally:
                if resp is not None:
                    try: resp.release_conn()
                    except Exception: pass
        try:
            with _opener(cur_url, proxy_url, follow=False).open(ur.Request(cur_url, headers=hdrs, method="GET"), timeout=timeout) as resp:
                status = getattr(resp, "status", 200)
                rh = {k.lower(): v for k, v in resp.headers.items()}
                if status in (301, 302, 303, 307, 308):
                    loc = rh.get("location")
                    if not loc:
                        raise UpstreamError(f"HTTP {status} missing Location")
                    next_url = up.urljoin(cur_url, loc)
                    hdrs = _redirect_headers(hdrs, cur_url, next_url)
                    cur_url = next_url
                    continue
                if (cl := rh.get("content-length", "").strip()).isdigit() and int(cl) > max_bytes: raise MediaTooLargeError("media exceeds max_bytes")
                if out_path:
                    written = 0
                    with open(out_path, "wb") as wf:
                        while chunk := resp.read(min(65536, max_bytes + 1 - written)):
                            written += len(chunk)
                            if written > max_bytes: raise MediaTooLargeError("media exceeds max_bytes")
                            wf.write(chunk)
                    return b"", rh, status
                buf = bytearray()
                while chunk := resp.read(min(65536, max_bytes + 1 - len(buf))):
                    buf.extend(chunk)
                    if len(buf) > max_bytes: raise MediaTooLargeError("media exceeds max_bytes")
                data, enc = bytes(buf), rh.get("content-encoding", "").lower()
                if data and not binary and enc in {"gzip", "deflate"}:
                    data = _bounded_decompress(data, enc, max_bytes)
                if len(data) > max_bytes: raise MediaTooLargeError("media exceeds max_bytes")
                return data, rh, status
        except (MediaTooLargeError, UnsupportedError, UpstreamError): raise
        except urllib.error.HTTPError as exc:
            code = exc.code
            loc = exc.headers.get("Location") if exc.headers else None
            exc.close()
            if code in (301, 302, 303, 307, 308) and loc:
                next_url = up.urljoin(cur_url, loc)
                hdrs = _redirect_headers(hdrs, cur_url, next_url)
                cur_url = next_url
                continue
            raise UpstreamError(f"HTTP {code} for {cur_url}") from exc
        except Exception as exc: raise UpstreamError(str(exc)) from exc
    raise UpstreamError("too many redirects")
def expand_short_url(raw_url: str, timeout: float = 6.0, proxy: str = "") -> str:
    cur = raw_url
    for _ in range(5):
        u = up.urlparse(cur); host = (u.hostname or "").lower()
        if host in {"b23.tv", "bili2233.cn"} and (m := RE_BVID.search(u.path)): return f"https://www.bilibili.com/video/{m.group(0)}" + (f"?{u.query}" if u.query else "")
        if host not in SHORTENERS:
            validate_public_url(cur, via_proxy=bool(proxy))
            return cur
        validate_public_url(cur, via_proxy=bool(proxy))
        loc: str | None = None
        pool = _get_pool(cur, proxy)
        if pool is not None:
            for meth in ("HEAD", "GET"):
                resp = None
                try:
                    resp = pool.request(meth, cur, headers={"User-Agent": MOBILE_UA}, preload_content=False, timeout=timeout, retries=False, redirect=False)
                    loc = resp.headers.get("Location") or resp.headers.get("location")
                    if loc:
                        break
                except SSRFBlockedError:
                    raise
                except Exception:
                    if meth == "GET": return cur
                finally:
                    if resp is not None:
                        try: resp.release_conn()
                        except Exception: pass
        else:
            for meth in ("HEAD", "GET"):
                try:
                    with _opener(cur, proxy, follow=False).open(ur.Request(cur, headers={"User-Agent": MOBILE_UA}, method=meth), timeout=timeout) as resp:
                        loc = resp.headers.get("Location")
                    if loc:
                        break
                except SSRFBlockedError:
                    raise
                except urllib.error.HTTPError as exc:
                    loc = exc.headers.get("Location") if exc.headers else None
                    exc.close()
                    if loc:
                        break
                except Exception:
                    if meth == "GET": return cur
        if not loc: return cur
        next_url = up.urljoin(cur, loc)
        validate_public_url(next_url, via_proxy=bool(proxy))
        cur = next_url
    validate_public_url(cur, via_proxy=bool(proxy))
    return cur
class _Ctx:
    __slots__ = ("to", "deadline", "proxy", "cookies")
    def __init__(self, to: float = 12.0, proxy: str = "", cookies: dict[str, str] | None = None):
        self.to = max(1.0, float(to or 12.0))
        self.deadline = time.monotonic() + self.to
        self.proxy, self.cookies = proxy, cookies or {}
    def rem(self, cap: float | None = None) -> float:
        r = max(1.0, self.deadline - time.monotonic())
        return min(r, cap) if cap else r
    def ck(self, plat: str) -> str: return (self.cookies.get(plat) or "").strip()
    def hdr(self, base: dict[str, str], plat: str = "", ck: str = "") -> dict[str, str]: c = ck.strip() if ck else (self.ck(plat) if plat else ""); return base | ({"Cookie": c} if c else {})
    def json(self, url: str, hdrs: dict[str, str] | None = None, to: float | None = None, mb: int = 2 << 20) -> dict[str, Any]: return json.loads(http_fetch(url, hdrs, self.rem(to), mb, self.proxy)[0])
    def html(self, url: str, hdrs: dict[str, str] | None = None, to: float | None = None, mb: int = 4 << 20) -> str:
        b, rh, _ = http_fetch(url, hdrs, self.rem(to), mb, self.proxy)
        m = re.search(r"charset=([^\s;]+)", rh.get("content-type", ""), re.I)
        try: return b.decode(m.group(1).strip("\"'") if m else "utf-8", errors="replace")
        except LookupError: return b.decode("utf-8", errors="replace")


class Extractor:
    def __init__(self) -> None:
        self.bili_api, self.bili_web, self.bili_live_api = "https://api.bilibili.com", "https://www.bilibili.com", "https://api.live.bilibili.com"
        self.douyin_share, self.weibo_mobile, self.netease_api = "https://www.iesdouyin.com", "https://m.weibo.cn", "https://music.163.com"
        self.twitter_api, self.twitter_fallback = "https://api.fxtwitter.com", "https://api.vxtwitter.com"
        self._lock, self._cache = threading.Lock(), {"wbi": ("", 0.0, 0.0), "buvid": ("", 0.0, 0.0)}
        self._session_inflight: threading.Event | None = None
        self.quiet_logs = False

    def _bili_session(self, hdrs: dict[str, str], c: _Ctx) -> tuple[str, str]:
        while True:
            now = time.time()
            with self._lock:
                need = [k for k, (v, exp, retry) in self._cache.items() if (not v or now > exp) and now > retry]
                if not need:
                    return self._cache["wbi"][0], self._cache["buvid"][0]
                if self._session_inflight is not None:
                    ev = self._session_inflight
                else:
                    ev = threading.Event()
                    self._session_inflight = ev
                    break
            if not ev.wait(timeout=min(max(0.2, c.deadline - time.monotonic()), 4.0)):
                return self._cache["wbi"][0], self._cache["buvid"][0]
        try:
            def _fetch(k: str) -> str:
                if k == "wbi":
                    img = dig(c.json(f"{self.bili_api}/x/web-interface/nav", hdrs, 3.0, 512 << 10), "data", "wbi_img") or {}
                    ik, sk = extract_wbi_stem(img.get("img_url", "")), extract_wbi_stem(img.get("sub_url", ""))
                    return derive_wbi_mixin_key(ik, sk) if ik and sk else ""
                d = c.json(f"{self.bili_api}/x/frontend/finger/spi", hdrs, 3.0, 256 << 10)
                b3, b4 = (dig(d, "data", "b_3") or "").strip(), (dig(d, "data", "b_4") or "").strip()
                return (f"buvid3={b3}; buvid4={b4}" if b4 else f"buvid3={b3}") if d.get("code") == 0 and b3 else ""
            # Use dedicated _SESSION_WORKERS pool so nested calls from _WORKERS never self-deadlock.
            futs, now2 = {k: _SESSION_WORKERS.submit(_fetch, k) for k in need}, time.time()
            for k, fut in futs.items():
                try: val = fut.result()
                except Exception: val = ""
                ttl, fttl = (43200, 120) if k == "wbi" else (86400, 300)
                with self._lock: cur = self._cache[k]; self._cache[k] = (val, now2 + ttl, 0.0) if val else (cur[0], cur[1], now2 + fttl)
            with self._lock: return self._cache["wbi"][0], self._cache["buvid"][0]
        finally:
            with self._lock:
                if self._session_inflight is not None:
                    self._session_inflight.set()
                    self._session_inflight = None
    def _bili_wbi(self, wbi_path: str, fb_url: str, params: dict[str, Any], mk: str, hdrs: dict[str, str], c: _Ctx, to: float | None = None) -> dict[str, Any] | None:
        for u in ([f"{self.bili_api}{wbi_path}?{sign_wbi_params(params, mk)}"] if mk else []) + [fb_url]:
            try:
                if (j := c.json(u, hdrs, to, 1 << 20)).get("code") == 0: return j.get("data") or {}
            except Exception: pass
        return None
    def extract(self, req: dict[str, Any]) -> dict[str, Any]:
        orig = (req.get("url") or "").strip()
        if not orig.startswith(("http://", "https://")): raise UnsupportedError("invalid or empty url")
        c = _Ctx(float(req.get("timeout_sec") or 12.0), (req.get("proxy_url") or "").strip(), req.get("cookies") if isinstance(req.get("cookies"), dict) else {})
        target = expand_short_url(orig, min(c.to, 6.0), c.proxy)
        plat = (req.get("platform") or "").strip().lower() or detect_platform(orig) or detect_platform(target)
        fn = getattr(self, f"_extract_{plat}", None) if plat in {"bilibili", "douyin", "xiaohongshu", "weibo", "kuaishou", "netease", "twitter", "amap", "google_maps", "travel_guide"} else None
        err: Exception | None = None
        if fn:
            try: return fn(orig, target, c, req)
            except SSRFBlockedError:
                raise
            except UnsupportedError as exc:
                if plat == "douyin" and "/user/" in up.urlparse(target).path.lower() and "modal_id=" not in target:
                    raise
                err = exc
            except Exception as exc:
                err = exc
                if not self.quiet_logs:
                    sys.stderr.write(f"[sidecar] native {plat} failed, trying yt-dlp: {type(exc).__name__}: {exc}\n")
        if yt_dlp is not None and not (isinstance(err, UpstreamError) and "blocked" in str(err).lower()) and c.rem() > 2.5:
            try: return self._extract_ytdlp(orig, target, plat or "generic", c)
            except SSRFBlockedError:
                raise
            except Exception as yexc: err = err or (yexc if fn else UnsupportedError(str(yexc)))
        raise err or UnsupportedError(f"unsupported platform: {plat or 'unknown'}")

    # --- Travel Links (AMap / Google Maps / Vertical Travel Sites) ---
    def _extract_amap(self, orig: str, target: str, c: _Ctx, req: dict[str, Any]) -> dict[str, Any]:
        u = up.urlparse(target)
        qs = up.parse_qs(u.query)
        name = first(*(qs.get("name") or []), *(qs.get("keyword") or []), *(qs.get("q") or []))
        lat, lon = "", ""
        if pos := first(*(qs.get("position") or []), *(qs.get("location") or [])):
            parts = [x.strip() for x in pos.split(",")]
            if len(parts) == 2:
                lon, lat = parts[0], parts[1]
        if (m := re.search(r"[?&]p=([^&]+)", target)) and not (lat and lon):
            seg = up.unquote(m.group(1)).split(",")
            if len(seg) >= 4:
                lat, lon = seg[1], seg[2]
                name = name or seg[3]
        if not name and not (lat and lon):
            raise UnsupportedError("amap url missing poi name or coordinates")
        summary = f"高德地图地点: {name}" if name else "高德地图分享点位"
        if lat and lon:
            summary += f"\n坐标: lat={lat}, lon={lon}"
        return make_result("amap", orig, canonical_url=target, title=name or "高德地图地点", summary=summary, raw_text=summary)

    def _extract_google_maps(self, orig: str, target: str, c: _Ctx, req: dict[str, Any]) -> dict[str, Any]:
        u = up.urlparse(target)
        if not (u.hostname or "").lower().endswith(("google.com", "goo.gl")) or ("/maps" not in u.path.lower() and (u.hostname or "").lower() != "maps.app.goo.gl"):
            raise UnsupportedError("not a google maps url")
        qs = up.parse_qs(u.query)
        name = first(*(qs.get("q") or []), *(qs.get("query") or []))
        if not name and (pm := re.search(r"/maps/place/([^/]+)", u.path)):
            name = up.unquote_plus(pm.group(1))
        lat, lon = "", ""
        if cm := re.search(r"@(-?\d+\.\d+),(-?\d+\.\d+)", target):
            lat, lon = cm.group(1), cm.group(2)
        elif qm := re.search(r"query=(-?\d+\.\d+)(?:%2C|,)(-?\d+\.\d+)", target, re.I):
            lat, lon = qm.group(1), qm.group(2)
        if not name and not (lat and lon):
            raise UnsupportedError("google maps url missing place or coordinates")
        summary = f"Google Maps: {name}" if name else "Google Maps Pin"
        if lat and lon:
            summary += f"\n坐标: lat={lat}, lon={lon}"
        return make_result("google_maps", orig, canonical_url=target, title=name or "Google Maps 地点", summary=summary, raw_text=summary)

    def _extract_travel_guide(self, orig: str, target: str, c: _Ctx, req: dict[str, Any]) -> dict[str, Any]:
        body = c.html(target, {"User-Agent": BROWSER_UA, "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8"})
        meta, head_title, main_body = parse_html(
            body,
            ids={"content", "article", "main", "post", "note-content"},
            cls={"article-content", "post-content", "vc_article", "note_content", "detail-content", "rich_media_content", "ctrip-content"},
        )
        title = first(meta.get("og:title", ""), meta.get("twitter:title", ""), head_title)
        if not title or any(bt in title.lower() for bt in BLOCKED_TITLES):
            raise UpstreamError("travel site blocked or gated")
        desc = first(meta.get("og:description", ""), meta.get("description", ""))
        pub = first(meta.get("article:published_time", ""), meta.get("article:modified_time", ""), meta.get("pubdate", ""))[:10]
        ld_lines: list[str] = []
        for jm in re.finditer(r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>', body, re.I | re.S):
            try:
                ld = json.loads(jm.group(1).strip())
                objs = ld if isinstance(ld, list) else [ld]
                for obj in objs[:3]:
                    if not isinstance(obj, dict):
                        continue
                    if not pub:
                        pub = first(str(obj.get("dateModified") or ""), str(obj.get("datePublished") or ""))[:10]
                    addr = obj.get("address")
                    if isinstance(addr, dict):
                        addr_s = " ".join(str(addr.get(k) or "") for k in ("addressRegion", "addressLocality", "streetAddress")).strip()
                        if addr_s:
                            ld_lines.append(f"地址: {addr_s}")
                    if oh := obj.get("openingHours"):
                        ld_lines.append(f"营业时间: {oh if isinstance(oh, str) else ', '.join(map(str, oh[:3]))}")
                    if geo := obj.get("geo"):
                        if isinstance(geo, dict) and geo.get("latitude") and geo.get("longitude"):
                            ld_lines.append(f"坐标: lat={geo['latitude']}, lon={geo['longitude']}")
                    if rt := obj.get("aggregateRating"):
                        if isinstance(rt, dict) and rt.get("ratingValue"):
                            ld_lines.append(f"评分: {rt['ratingValue']} ({rt.get('reviewCount', '')})")
            except Exception:
                pass
        caution = "[来源提示: 商业攻略/UGC平台内容，票价/营业态/推荐倾向须经官网或本地评价交叉核验]"
        body_excerpt = clip(main_body, 2200) if main_body and len(main_body) > len(desc) + 40 else ""
        raw_text = raw_doc(
            title,
            f"Published: {pub}" if pub else "",
            caution,
            desc,
            *ld_lines,
            f"\nBody Excerpt:\n{body_excerpt}" if body_excerpt else "",
        )
        return make_result(
            "travel_guide", orig, canonical_url=target,
            title=clip(title, 120), published_at=pub, summary=clip(raw_doc(desc, *ld_lines), 600),
            raw_text=clip(raw_text, 3600), cover_url=norm_https(meta.get("og:image", "")),
        )

    # --- Bilibili ---
    def _extract_bilibili(self, orig: str, target: str, c: _Ctx, req: dict[str, Any]) -> dict[str, Any]:
        deep = bool(req.get("deep", True))
        u = up.urlparse(target); host, hdr = (u.hostname or "").lower(), c.hdr(BILI_REF | {"Origin": "https://www.bilibili.com"}, "bilibili")
        if host == "live.bilibili.com" and (m := re.match(r"^/(?:blanc/|h5/)?(\d+)(?:/|$)", u.path)): return self._bili_live(orig, m.group(1), hdr, c)
        if m := re.search(r"(?i)/bangumi/play/(ep|ss)(\d+)", u.path): return self._bili_bangumi(orig, m.group(1).lower(), m.group(2), hdr, c)
        bv, av = RE_BVID.search(target), re.search(r"(?i)(?:^|/)av(\d+)(?:$|[/?#])", u.path)
        if bv or av:
            q = up.parse_qs(u.query); pr, t, sp = (q.get("p") or [""])[0], (q.get("t") or [""])[0].strip(), (q.get("start_progress") or [""])[0].strip()
            start = int(sp) // 1000 if sp.isdigit() and int(sp) >= 1000 else 0
            if t:
                try:
                    tf = float(t)
                    if math.isfinite(tf):
                        start = max(0, int(tf))
                except (ValueError, OverflowError):
                    if (m := re.match(r"(?i)^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?$", t)) and any(m.groups()):
                        start = int(m.group(1) or 0) * 3600 + int(m.group(2) or 0) * 60 + int(m.group(3) or 0)
            return self._bili_video(orig, bv.group(0) if bv else "", "" if bv else av.group(1), int(pr) if pr.isdigit() and int(pr) >= 1 else 1, start, deep, hdr, c)
        if (host == "t.bilibili.com" or "/opus/" in u.path.lower() or "/dynamic/" in u.path.lower()) and (m := re.search(r"/(?:opus|dynamic)/(\d{15,})|^/(\d{15,})", u.path)):
            return self._bili_opus(orig, m.group(1) or m.group(2), hdr, c)
        if m := re.search(r"(?i)/read/cv(\d+)", u.path): return self._bili_article(orig, m.group(1), hdr, c)
        raise UnsupportedError("unsupported bilibili url")
    def _bili_video(self, orig: str, bvid: str, aid: str, page: int, start: int, deep: bool, base_hdr: dict[str, str], c: _Ctx) -> dict[str, Any]:
        qp = f"bvid={up.quote(bvid)}" if bvid else f"aid={up.quote(aid)}"
        fv, fs = _WORKERS.submit(c.json, f"{self.bili_api}/x/web-interface/view?{qp}", base_hdr), _WORKERS.submit(self._bili_session, base_hdr, c)
        view, (mk, gck) = fv.result(), fs.result()
        d = view.get("data") or {}
        if view.get("code") != 0 or not (d.get("title") or "").strip(): raise UpstreamError(f"bilibili view code={view.get('code')}")
        hdr, pages = c.hdr(base_hdr, ck=merge_bili_cookie(c.ck("bilibili"), gck)), d.get("pages") or []
        cid, dur, part = int(d.get("cid") or 0), int(d.get("duration") or 0), ""
        if 1 < page <= len(pages): p = pages[page - 1]; cid, dur, part = int(p.get("cid") or cid), int(p.get("duration") or dur), (p.get("part") or "").strip()
        elif not cid and pages: cid = int(pages[0].get("cid") or 0)
        rbvid, raid = d.get("bvid") or bvid, int(d.get("aid") or 0)
        canon = (f"https://www.bilibili.com/video/{rbvid}" if rbvid else f"https://www.bilibili.com/video/av{raid}") + (f"?p={page}" if page > 1 else "")
        staff = [s["name"].strip() for s in (d.get("staff") or [])[:4] if (s.get("name") or "").strip()]
        author = (" / ".join(staff) + (f" 等{len(d['staff'])}人" if len(d.get("staff") or []) > 4 else "")) if len(staff) > 1 else (dig(d, "owner", "name") or "").strip()
        st, pub, sub_t = d.get("stat") or {}, ts_date(d.get("pubdate")), 8.0 if deep else 3.2
        stats = fmt_stats([(st.get("view"), "播放"), (st.get("danmaku"), "弹幕"), (st.get("like"), "赞"), (st.get("coin"), "币"), (st.get("favorite"), "藏")], d.get("tname", ""), f"时长 {fmt_dur(dur)}")
        fai = _WORKERS.submit(self._bili_ai, rbvid, cid, int(dig(d, "owner", "mid") or 0), mk, hdr, c, sub_t) if cid and rbvid and mk else None
        fsub = _WORKERS.submit(self._bili_subtitles, rbvid, cid, mk, hdr, c, sub_t) if cid and rbvid else None
        frep = _WORKERS.submit(self._bili_replies, raid, 5 if deep else 3, mk, hdr, c, sub_t) if raid else None
        ai_sum, ai_out = fai.result() if fai else ("", "")
        vps, sub_plain, sub_ts, sub_lang = fsub.result() if fsub else ([], "", "", "")
        pinned, top_short, top_raw = frep.result() if frep else ("", [], [])
        title = d["title"].strip() + (f" [P{page}: {part}]" if part and part not in d["title"] else "")
        desc, argue = "" if (dc := collapse(d.get("desc", ""))) == "-" else dc, collapse(dig(d, "argue_info", "argue_msg") or "")
        dyn = "" if (dn := collapse(d.get("dynamic", ""))) in ("-", desc) else dn
        page_lines = "\n".join(f"  P{p['page']} ({fmt_dur(p.get('duration', 0))}): {p.get('part', '')}{' [CURRENT]' if p['page'] == page else ''}" for p in pages[:15])
        raw_text = raw_doc(
            f"Bilibili {rbvid}\nTitle: {title}\nUP: {author} | {stats}" + (f" | Published: {pub}" if pub else ""),
            f"Collection: {dig(d, 'ugc_season', 'title').strip()}" if dig(d, "ugc_season", "title") else "", f"Official Notice: {argue}" if argue else "",
            f"Description: {desc}" if desc else "", f"Author Note: {dyn}" if dyn else "", f"Pages:\n{page_lines}" if len(pages) > 1 else "",
            ("Chapters:\n" + "\n".join(f"  - {v}" for v in vps)) if vps else "", ("\nAI Summary:\n" + (f"  {ai_sum}\n" if ai_sum else "") + ai_out) if (ai_sum or ai_out) else "",
            f"\nUP Pinned Comment:\n  {pinned}" if pinned else "", ("\nTop Comments:\n" + "\n".join(f"  - {x}" for x in top_raw)) if top_raw else "",
            f"\nSubtitles{f' ({sub_lang})' if sub_lang else ''}:\n{clip(sub_ts, 24000)}" if sub_ts else "",
        )
        extra = [x for x in [f"字幕摘录: {clip(sub_plain, 260)}" if not ai_sum and sub_plain else "", f"UP置顶: {clip(pinned, 140)}" if pinned else ""] + top_short[:2] if x]
        summary = clip(ai_sum, 240) if ai_sum else " | ".join(x for x in [clip(desc or dyn, 220), collapse(clip(" ".join(extra), 240))] if x)
        if start > 0:
            ts_pairs = [(int(m.group(1)) * (3600 if m.group(3) else 60) + int(m.group(2)) * (60 if m.group(3) else 1) + int(m.group(3) or 0), ln.strip()) for ln in sub_ts.splitlines() if (m := RE_TS_LINE.search(ln))]
            near = [s for sec, s in ts_pairs if max(0, start - 20) <= sec <= start + 90]
            closest = min(ts_pairs, key=lambda p: abs(p[0] - start)) if ts_pairs else (1 << 30, "")
            tag, win = fmt_dur(start), " ".join(near) if near else (closest[1] if abs(closest[0] - start) <= 120 else "")
            summary = f"[空降定位 {tag}]{f' {clip(win, 240)}' if win else ''}" + (f" | {summary}" if summary else "")
            if win: raw_text = f"Requested Timestamp Focus ({tag}):\n  {clip(win, 900)}\n\n{raw_text}"
        return make_result("bilibili", orig, canonical_url=canon, title=title, author=author, summary=summary, raw_text=raw_text, stats=stats, published_at=pub, duration_sec=dur, cover_url=norm_https(d.get("pic", ""), True), cover_headers=BILI_REF, bvid=rbvid, cid=cid, has_subtitles=bool(sub_ts or ai_sum), ai_summary=ai_sum, pinned_comment=pinned, top_comments="\n".join(top_short), argue_msg=argue)
    def _bili_ai(self, bvid: str, cid: int, up_mid: int, mk: str, hdr: dict[str, str], c: _Ctx, to: float) -> tuple[str, str]:
        try:
            j = c.json(f"{self.bili_api}/x/web-interface/view/conclusion/get?{sign_wbi_params({'bvid': bvid, 'cid': cid} | ({'up_mid': up_mid} if up_mid > 0 else {}), mk)}", hdr, to, 512 << 10)
            if j.get("code") != 0 or dig(j, "data", "code") != 0: return "", ""
            mr, out = dig(j, "data", "model_result") or {}, []
            for sec in (mr.get("outline") or [])[:12]:
                if t := collapse(sec.get("title", "")): out.append(f"  [{fmt_dur(sec.get('timestamp', 0))}] {t}")
                out.extend(f"    - [{fmt_dur(pt.get('timestamp', 0))}] {x}" for pt in (sec.get("part_outline") or [])[:6] if (x := collapse(pt.get("content", ""))))
            return collapse(mr.get("summary", "")), "\n".join(out)
        except Exception: return "", ""
    def _bili_subtitles(self, bvid: str, cid: int, mk: str, hdr: dict[str, str], c: _Ctx, to: float) -> tuple[list[str], str, str, str]:
        if not (pl := self._bili_wbi("/x/player/wbi/v2", f"{self.bili_api}/x/player/v2?bvid={up.quote(bvid)}&cid={cid}", {"bvid": bvid, "cid": cid}, mk, hdr, c, to)): return [], "", "", ""
        vps = [f"[{fmt_dur(v.get('from', 0))}] {x}" for v in (pl.get("view_points") or [])[:12] if (x := collapse(v.get("content", "")))]
        if not (subs := [s for s in (dig(pl, "subtitle", "subtitles") or []) if (s.get("subtitle_url") or "").strip()]): return vps, "", "", ""
        pm = {"zh-cn": 100, "zh-hans": 100, "ai-zh": 90, "zh-hk": 80, "zh-tw": 80, "zh-hant": 80, "en-us": 50, "en": 50}
        chosen = max(subs, key=lambda s: pm.get(l := (s.get("lan") or "").lower(), 75 if l.startswith("zh") or "中文" in (s.get("lan_doc") or "").lower() else (40 if l.startswith("en") or l == "ai-en" else 10)))
        try: segs = c.json(norm_https(chosen["subtitle_url"], True), None, to, 3 << 20).get("body") or []
        except Exception: return vps, "", "", ""
        plain, ts_lines, last_m = [], [], -999
        for seg in segs:
            if not (txt := collapse(seg.get("content", ""))): continue
            plain.append(txt); cur = max(0, int(seg.get("from") or 0))
            if last_m < 0 or cur - last_m >= 45: ts_lines.append(f"[{fmt_dur(cur)}] {txt}"); last_m = cur
            else: ts_lines[-1] += " " + txt
        return vps, " ".join(plain), "\n".join(ts_lines), first(chosen.get("lan_doc"), chosen.get("lan"))
    def _bili_replies(self, aid: int, limit: int, mk: str, hdr: dict[str, str], c: _Ctx, to: float) -> tuple[str, list[str], list[str]]:
        p = {"type": 1, "oid": aid, "mode": 3, "pagination_str": '{"offset":""}', "plat": 1, "web_location": 1315875}
        if not (data := self._bili_wbi("/x/v2/reply/wbi/main", f"{self.bili_api}/x/v2/reply?type=1&oid={aid}&sort=2&ps={limit + 3}", p, mk, hdr, c, to)): return "", [], []
        pinned, short, raw = collapse(dig(dig(data, "top", "upper") or dig(data, "upper", "top"), "content", "message") or ""), [], []
        for r in data.get("replies") or []:
            msg = collapse(dig(r, "content", "message") or ""); no_em = RE_EMOTE.sub("", msg).strip()
            if len(no_em) <= 1 or (len(no_em) <= 6 and no_em.lower() in LOW_REPLIES) or (pinned and msg == pinned): continue
            un = dig(r, "member", "uname") or ""; raw.append(f"{un} (♥{int(r.get('like') or 0)}): {msg}"); short.append(f"热评({un}): {clip(msg, 95)}")
            if len(raw) >= limit: break
        return pinned, short, raw
    def _bili_opus(self, orig: str, oid: str, base_hdr: dict[str, str], c: _Ctx) -> dict[str, Any]:
        mk, gck = self._bili_session(base_hdr, c)
        hdr = c.hdr(base_hdr, ck=merge_bili_cookie(c.ck("bilibili"), gck))
        data = self._bili_wbi("/x/polymer/web-dynamic/v1/detail", f"{self.bili_api}/x/polymer/web-dynamic/v1/detail?id={oid}&features=itemOpusStyle", {"id": oid, "features": "itemOpusStyle", "web_location": "333.1368"}, mk, hdr, c)
        author = title = full = cover = rep_a = rep_t = ""; images, ms = [], {}
        if data and (item := data.get("item")):
            _pics = lambda maj: collect_imgs(dig(maj, "opus", "pics") or dig(maj, "draw", "items"), lambda x: (x.get("url") or x.get("src", ""), x.get("width"), x.get("height")), BILI_REF, True)
            mods = item.get("modules") or {}; md, ms = mods.get("module_dynamic") or {}, mods.get("module_stat") or {}; maj = md.get("major") or {}
            author, title, text = (dig(mods, "module_author", "name") or "").strip(), (dig(maj, "opus", "title") or "").strip(), first(dig(maj, "opus", "summary", "text"), dig(md, "desc", "text"))
            images, cover = _pics(maj), norm_https(dig(maj, "archive", "cover") or "", True)
            if o := item.get("orig"):
                om = o.get("modules") or {}; omd = om.get("module_dynamic") or {}; omaj = omd.get("major") or {}
                rep_a, o_arch = (dig(om, "module_author", "name") or "").strip(), dig(omaj, "archive", "title") or ""
                rep_t = first(dig(omaj, "opus", "summary", "text"), dig(omd, "desc", "text"), f"[视频] {o_arch}" if o_arch else "")
                images, cover = images or _pics(omaj), cover or norm_https(dig(omaj, "archive", "cover") or "", True)
            full, title = (text + (f"\n转发自 @{rep_a}: {collapse(rep_t)}" if rep_t else "")).strip(), title or dig(maj, "archive", "title") or clip(collapse(text or rep_t), 48)
        else:
            if not (st := extract_js_json(c.html(f"{self.bili_web}/opus/{oid}", hdr), "window.__INITIAL_STATE__")): raise UpstreamError("bilibili opus blocked")
            mods_s = dig(st, "detail", "modules") or []
            by_t = {m.get("module_type"): m for m in mods_s}
            author, title, ms = (dig(by_t.get("MODULE_TYPE_AUTHOR"), "module_author", "name") or "").strip(), (dig(by_t.get("MODULE_TYPE_TITLE"), "module_title", "text") or "").strip(), dig(by_t.get("MODULE_TYPE_STAT"), "module_stat") or {}
            lines, raw_pics = [], [p for m in mods_s for p in (dig(m, "module_top", "display", "album", "pics") or [])]
            for para in (p for m in mods_s for p in (dig(m, "module_content", "paragraphs") or [])):
                if w := "".join(dig(nd, "word", "words") or "" for nd in (dig(para, "text", "nodes") or [])).strip(): lines.append(w)
                raw_pics.extend(dig(para, "pic", "pics") or [])
            images, full = collect_imgs(raw_pics, lambda x: (x.get("url", ""), x.get("width"), x.get("height")), BILI_REF, True), "\n".join(lines).strip()
            title = title or clip(collapse(full), 48) or f"B站动态 {oid}"
        if not title and not full and not images: raise UnsupportedError("empty bilibili opus")
        stats = fmt_stats([(dig(ms, "like", "count"), "赞"), (dig(ms, "comment", "count"), "评"), (dig(ms, "forward", "count"), "转发")], f"含{len(images)}张图" if images else "")
        return make_result("bilibili", orig, canonical_url=f"https://www.bilibili.com/opus/{oid}", title=title, author=author, stats=stats, summary=clip(collapse(full), 280), raw_text=f"Bilibili Dynamic {oid}\nAuthor: {author}\nTitle: {title}\nStats: {stats}\nContent:\n{clip(full, 6000)}", cover_url=images[0]["url"] if images else cover, cover_headers=BILI_REF, images=images, repost_author=rep_a, repost_text=collapse(rep_t))
    def _bili_article(self, orig: str, cvid: str, hdr: dict[str, str], c: _Ctx) -> dict[str, Any]:
        j = c.json(f"{self.bili_api}/x/article/viewinfo?id={cvid}", hdr, mb=1 << 20); d = j.get("data") or {}
        if j.get("code") != 0 or not (d.get("title") or "").strip(): raise UnsupportedError("empty bilibili article")
        body_txt = ""
        try:
            meta, _, body_txt = parse_html(c.html(f"{self.bili_web}/read/cv{cvid}", hdr, 5.0, 2 << 20), {"article-content"}, {"article-holder", "opus-module-content", "read-article-holder"})
            body_txt = body_txt or collapse(first(meta.get("description"), meta.get("og:description")))
        except Exception: pass
        st = d.get("stats") or {}; stats = fmt_stats([(st.get("view"), "阅读"), (st.get("like"), "赞"), (st.get("coin"), "币"), (st.get("favorite"), "藏")], "专栏")
        raw = raw_doc(f"Bilibili Article cv{cvid}\nTitle: {d['title']}\nAuthor: {d.get('author_name', '')}\nStats: {stats}", f"\nContent:\n{clip(body_txt, 7500)}" if body_txt else "")
        return make_result("bilibili", orig, canonical_url=f"https://www.bilibili.com/read/cv{cvid}", title=d["title"].strip(), author=(d.get("author_name") or "").strip(), stats=stats, summary=clip(body_txt, 280), raw_text=raw, cover_url=norm_https(first(d.get("banner_url"), (d.get("image_urls") or [""])[0]), True), cover_headers=BILI_REF)
    def _bili_bangumi(self, orig: str, kind: str, bid: str, hdr: dict[str, str], c: _Ctx) -> dict[str, Any]:
        j = c.json(f"{self.bili_api}/pgc/view/web/season?{'ep_id' if kind == 'ep' else 'season_id'}={bid}", hdr); r = j.get("result") or {}
        if j.get("code") != 0 or not (r.get("title") or "").strip(): raise UnsupportedError("empty bilibili bangumi")
        title, cover = r["title"].strip(), norm_https(r.get("cover", ""), True)
        if kind == "ep" and (ep := next((e for e in (r.get("episodes") or []) if str(e.get("id")) == bid), None)):
            lbl = " ".join(x for x in [(ep.get("title") or "").strip(), (ep.get("long_title") or "").strip()] if x)
            title, cover = (f"{title} 第{lbl}话" if lbl else title), norm_https(ep.get("cover", ""), True) or cover
        st, score, ev = r.get("stat") or {}, dig(r, "rating", "score") or 0, collapse(r.get("evaluate", ""))
        stats = fmt_stats([(st.get("views"), "播放"), (st.get("favorites"), "追番")], f"评分 {score:.1f}" if score > 0 else "", (dig(r, "new_ep", "desc") or "").strip())
        return make_result("bilibili", orig, canonical_url=f"https://www.bilibili.com/bangumi/play/{kind}{bid}", title=title, stats=stats, summary=clip(ev, 280), raw_text=f"Bilibili Bangumi {kind}{bid}\nTitle: {title}\nStats: {stats}\nSynopsis:\n{ev}", cover_url=cover, cover_headers=BILI_REF)
    def _bili_live(self, orig: str, room_id: str, hdr: dict[str, str], c: _Ctx) -> dict[str, Any]:
        j = c.json(f"{self.bili_live_api}/room/v1/Room/get_info?room_id={room_id}", hdr, mb=1 << 20); d = j.get("data") or {}
        if j.get("code") != 0 or not (d.get("title") or "").strip(): raise UnsupportedError("empty bilibili live")
        anchor = ""
        if d.get("uid"):
            try: anchor = (dig(c.json(f"{self.bili_live_api}/live_user/v1/Master/info?uid={d['uid']}", hdr, 2.5, 256 << 10), "data", "info", "uname") or "").strip()
            except Exception: pass
        ls, area, parea = int(d.get("live_status") or 0), d.get("area_name") or "", d.get("parent_area_name") or ""
        stats = fmt_stats([(d.get("online") if ls == 1 else 0, "人气"), (d.get("attention"), "粉丝")], {1: "直播中", 2: "轮播中"}.get(ls, "未开播"), f"{parea}/{area}" if parea and area and parea != area else area)
        desc, cid, lt = collapse(strip_html(d.get("description", ""))), str(d.get("room_id") or room_id), d.get("live_time") or ""
        return make_result("bilibili", orig, canonical_url=f"https://live.bilibili.com/{cid}", title=d["title"].strip(), author=anchor, published_at=lt if ls == 1 and not lt.startswith("0000") else "", stats=stats, summary=clip(desc, 220), raw_text=f"Bilibili Live Room {cid}\nTitle: {d['title']}\nStreamer: {anchor}\nStatus: {stats}\nDescription: {desc}", cover_url=norm_https(first(d.get("keyframe"), d.get("user_cover")), True), cover_headers=BILI_REF)

    # --- Douyin, Xiaohongshu, Weibo, Kuaishou, Netease, Twitter ---
    def _extract_douyin(self, orig: str, target: str, c: _Ctx, _: dict[str, Any]) -> dict[str, Any]:
        u = up.urlparse(target); is_note = "/note/" in u.path.lower() or "/slides/" in u.path.lower()
        aid = m.group(1) if (m := re.search(r"/(?:video|note|slides|share/video|share/note)/(\d{10,25})", u.path)) else first((up.parse_qs(u.query).get("modal_id") or [""])[0])
        if not aid.isdigit(): raise UnsupportedError("douyin aweme_id not found")
        base, path = self.douyin_share.rstrip("/"), f"/share/{'slides' if is_note else 'video'}/{aid}/"
        hdr = c.hdr({"User-Agent": MOBILE_UA, "Referer": base + "/"}, "douyin")
        try: html_str = c.html(base + path, hdr)
        except UpstreamError:
            if not is_note: raise
            html_str = c.html(f"{base}/share/video/{aid}/", hdr)
        loader = (extract_js_json(html_str, "window._ROUTER_DATA") or {}).get("loaderData") or {}
        if not (item := next((items[0] for k, v in loader.items() if any(t in k.lower() for t in ("video", "note", "slides")) and (items := dig(v, "videoInfoRes", "item_list"))), None)):
            meta, pg_t, _ = parse_html(c.html(base + path, {"User-Agent": BOT_UA}))
            title = re.sub(r"\s*-\s*抖音$", "", first(meta.get("lark:url:video_title"), meta.get("og:title"), pg_t)).strip()
            if not title or title.startswith(("在抖音记录美好生活", "抖音-记录美好生活")) or any(b in title.lower() for b in BLOCKED_TITLES): raise UpstreamError("douyin blocked")
            desc, author, pub, like_s = first(meta.get("description"), meta.get("og:description")), "", "", ""
            if m := re.search(r"-\s*([^-]+?)于(\d{8})发布在抖音(?:，已经收获了([^个，。]+?)个喜欢)?", desc):
                author, d8 = m.group(1).strip(), m.group(2); pub, like_s = f"{d8[:4]}-{d8[4:6]}-{d8[6:8]}", f"{m.group(3).strip()}赞" if m.group(3) and m.group(3).strip() else ""
            return make_result("douyin", orig, canonical_url=f"https://www.douyin.com/{'note' if is_note else 'video'}/{aid}", title=clip(title, 60), author=author, published_at=pub, stats=like_s, summary=clip(desc.split(" - ")[0] if " - " in desc else title, 300), raw_text=f"Douyin {aid}\nTitle: {title}\nAuthor: {author}\nPublished: {pub}\n\n{desc}".strip(), cover_url=norm_https(first(meta.get("lark:url:video_cover_image_url"), meta.get("og:image"))), cover_headers={"User-Agent": BROWSER_UA, "Referer": "https://www.douyin.com/"})
        desc, author, dur = collapse(item.get("desc", "")), (dig(item, "author", "nickname") or "").strip(), int((item.get("duration") or dig(item, "video", "duration") or 0) // 1000)
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://www.iesdouyin.com/"}
        images, video, audio = collect_imgs(item.get("images"), lambda im: (pick_img(im.get("url_list") or []), im.get("width"), im.get("height")), mhdr), None, None
        if images and (m_urls := dig(item, "music", "play_url", "url_list")) and (au := next((x.strip() for x in m_urls if isinstance(x, str) and x.strip()), "")):
            audio = {"url": au, "headers": dict(mhdr)}
        elif not images:
            vo = item.get("video") or {}
            cand_lists: list[Any] = [dig(vo, "play_addr", "url_list"), dig(vo, "play_addr_h264", "url_list")]
            bit_rates = [br for br in (vo.get("bit_rate") or []) if isinstance(br, dict)]
            bit_rates.sort(key=lambda br: (int(br.get("is_h265") or 0), int(dig(br, "play_addr", "data_size") or 0)))
            cand_lists.extend(dig(br, "play_addr", "url_list") for br in bit_rates)
            raw_vu = next((x.strip() for ul in cand_lists if isinstance(ul, list) for x in ul if isinstance(x, str) and x.strip()), "")
            if vu := raw_vu.replace("/playwm/", "/play/", 1).replace("playwm", "play", 1):
                video = vid_obj(vu, mhdr, dur, vo.get("width"), vo.get("height"))
        cover, st = images[0]["url"] if images else norm_https(first(*(dig(item, "video", "cover", "url_list") or []))), item.get("statistics") or {}
        stats = fmt_stats([(st.get("digg_count"), "赞"), (st.get("comment_count"), "评"), (st.get("collect_count"), "藏"), (st.get("share_count"), "转")], f"图文 {len(images)}张" if images else (f"时长 {fmt_dur(dur)}" if dur else ""))
        pub, music = ts_date(item.get("create_time")), (dig(item, "music", "title") or "").strip()
        raw = raw_doc(f"Douyin {aid}\nAuthor: {author}\nStats: {stats}", f"Published: {pub}" if pub else "", f"Music: {music}" if music else "", f"\nContent:\n{desc}" if desc else "")
        return make_result("douyin", orig, canonical_url=f"https://www.douyin.com/{'note' if images else 'video'}/{aid}", title=clip(desc, 60) or (f"{author} 的抖音作品" if author else f"抖音作品 {aid}"), author=author, summary=clip(desc, 300), raw_text=raw, stats=stats, published_at=pub, duration_sec=dur, cover_url=cover, cover_headers=mhdr, images=images, video=video, audio=audio)
    def _extract_xiaohongshu(self, orig: str, target: str, c: _Ctx, _: dict[str, Any]) -> dict[str, Any]:
        nid_hint = m.group(1) if (m := re.search(r"/(?:explore|discovery/item|item|notes|user/profile/[^/]+)/([0-9a-zA-Z]{16,32})", up.urlparse(target).path)) else ""
        mhdr, html_str = {"User-Agent": MOBILE_UA, "Referer": "https://www.xiaohongshu.com/"}, ""; hdr = c.hdr(mhdr, "xiaohongshu")
        for ua in (MOBILE_UA, BROWSER_UA):
            try: html_str = c.html(target, hdr | {"User-Agent": ua}, mb=5 << 20)
            except Exception:
                if ua == MOBILE_UA: raise
                continue
            if st := extract_js_json(html_str, "window.__INITIAL_STATE__"):
                nd = dig(st, "note", "noteDetailMap") or {}
                cands = [dig(st, "noteData", "data", "noteData"), dig(st, "noteData", "noteData"), dig(nd, nid_hint, "note"), *[dig(v, "note") for v in nd.values()], dig(st, "note", "note")]
                if note := next((n for n in cands if isinstance(n, dict) and any((n.get("title"), n.get("desc"), n.get("imageList"), dig(n, "video", "consumer", "originVideoKey"), dig(n, "video", "media", "stream", "h264"), dig(n, "video", "media", "stream", "h265")))), None):
                    nid, title, desc = first(note.get("noteId"), nid_hint), collapse(RE_XHS_TOPIC.sub(" ", note.get("title") or "")), collapse(RE_XHS_TOPIC.sub(" ", note.get("desc") or ""))
                    author, stream = first(dig(note, "user", "nickName"), dig(note, "user", "nickname")), dig(note, "video", "media", "stream") or {}
                    def _pick_xhs_stream(st_map: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
                        for codec in ("h264", "h265"):
                            items = [x for x in (st_map.get(codec) or []) if isinstance(x, dict)]
                            valid = []
                            for it in items:
                                u = first(it.get("masterUrl"), *((it.get("backupUrls") or [])[:2]))
                                if u:
                                    sz = int(it.get("size") or 0)
                                    valid.append((it, norm_https(u), sz))
                            if valid:
                                fitting = [v for v in valid if v[2] == 0 or v[2] <= DEFAULT_MAX_MEDIA_BYTES]
                                chosen = max(fitting, key=lambda v: (int(v[0].get("height") or 0) <= 1080, int(v[0].get("height") or 0))) if fitting else min(valid, key=lambda v: v[2])
                                return chosen[0], chosen[1]
                        return None, ""
                    s0, s_url = _pick_xhs_stream(stream)
                    dur = int(dig(note, "video", "capa", "duration") or dig(note, "video", "media", "video", "duration") or ((s0.get("videoDuration", 0) // 1000) if s0 else 0))
                    images = collect_imgs(note.get("imageList"), lambda im: (first(im.get("urlDefault"), im.get("urlPre"), im.get("url")), im.get("width"), im.get("height")), mhdr)
                    cover, key = norm_https(first(dig(note, "cover", "urlDefault"), dig(note, "cover", "urlPre"), dig(note, "cover", "url"))) or (images[0]["url"] if images else ""), (dig(note, "video", "consumer", "originVideoKey") or "").strip()
                    vurl = s_url or (f"https://sns-video-bd.xhscdn.com/{key.lstrip('/')}" if key else "")
                    info, ktag = note.get("interactInfo") or {}, (f"视频 {fmt_dur(dur)}" if dur else "视频") if note.get("type") == "video" else (f"图文 {len(images)}张" if images else "")
                    stats = fmt_stats([(info.get("likedCount"), "赞"), (info.get("collectedCount"), "藏"), (info.get("commentCount"), "评")], ktag, f"IP:{note['ipLocation']}" if note.get("ipLocation") else "")
                    pub, tags, title = ts_date(note.get("time")), [f"#{t['name'].strip()}" for t in (note.get("tagList") or [])[:6] if (t.get("name") or "").strip()], title or clip(desc, 50)
                    # Extract embedded high-signal/pitfall comments when available in __INITIAL_STATE__ (debunking ads/filters).
                    xhs_comments: list[str] = []
                    pitfall_cues = ("避雷", "踩坑", "别去", "排队", "难吃", "倒闭", "关门", "广子", "广告", "照骗", "商业化", "太贵", "不值", "装修", "预约", "关了", "搬了", "坑")
                    raw_cmts = (
                        dig(nd, nid_hint, "comments", "list")
                        or dig(nd, nid, "comments", "list")
                        or dig(st, "note", "comments", "list")
                        or dig(st, "noteData", "data", "comments")
                        or []
                    )
                    if isinstance(raw_cmts, list):
                        scored_cmts: list[tuple[int, str]] = []
                        for cm in raw_cmts[:30]:
                            if not isinstance(cm, dict):
                                continue
                            ct = collapse(RE_EMOTE.sub("", str(cm.get("content") or "")))
                            if len(ct) < 4 or ct in LOW_REPLIES:
                                continue
                            likes = int(cm.get("likeCount") or cm.get("likedCount") or 0)
                            hit_pit = any(k in ct for k in pitfall_cues)
                            u_nm = first(dig(cm, "userInfo", "nickname"), dig(cm, "user", "nickname"))
                            line = f"- {u_nm + ': ' if u_nm else ''}{clip(ct, 140)}" + (f" ({likes}赞)" if likes > 0 else "")
                            scored_cmts.append(((100000 if hit_pit else 0) + likes, line))
                        scored_cmts.sort(key=lambda x: x[0], reverse=True)
                        xhs_comments = [ln for _, ln in scored_cmts[:5]]
                    top_cmts_str = "\n".join(xhs_comments)
                    raw = raw_doc(
                        f"Xiaohongshu Note {nid}\nTitle: {title}\nAuthor: {author}\nStats: {stats}",
                        f"Published: {pub}" if pub else "",
                        f"Tags: {' '.join(tags)}" if tags else "",
                        f"\nContent:\n{clip(desc, 6000)}" if desc else "",
                        f"\nTop/Pitfall Comments:\n{top_cmts_str}" if top_cmts_str else "",
                    )
                    return make_result("xiaohongshu", orig, canonical_url=f"https://www.xiaohongshu.com/explore/{nid}" if nid else orig, title=title, author=author, published_at=pub, stats=stats, summary=clip(desc, 300), raw_text=raw, top_comments=top_cmts_str, cover_url=cover, cover_headers=mhdr, images=images, video=vid_obj(vurl, mhdr, dur, (s0 or {}).get("width"), (s0 or {}).get("height")) if vurl else None, duration_sec=dur)
        meta, _, _ = parse_html(html_str)
        title, desc = re.sub(r"\s*-\s*小红书$", "", meta.get("og:title", "")).strip(), first(meta.get("og:description"), meta.get("description"))
        if (not title and not desc) or any(b in title.lower() for b in BLOCKED_TITLES): raise UpstreamError("xiaohongshu blocked")
        cover = norm_https(meta.get("og:image", ""))
        return make_result("xiaohongshu", orig, canonical_url=f"https://www.xiaohongshu.com/explore/{nid_hint}" if nid_hint else target, title=clip(title, 90), summary=clip(desc, 300), raw_text=f"Xiaohongshu Note {nid_hint}\nTitle: {title}\n\n{desc}", cover_url=cover, cover_headers=mhdr, images=[img_obj(cover, mhdr)] if cover else [])
    def _extract_weibo(self, orig: str, target: str, c: _Ctx, _: dict[str, Any]) -> dict[str, Any]:
        path = up.urlparse(target).path
        wid = m.group(1) if (m := re.match(r"^/(?:\d+/)?(?:detail|status|statuses)/([0-9A-Za-z]+)", path)) else (m.group(1) if (m := re.match(r"^/\d+/([0-9A-Za-z]{6,20})(?:/|$)", path)) and m.group(1).lower() not in {"detail", "status", "statuses", "profile", "home"} else "")
        if not wid: raise UnsupportedError("weibo status id not found")
        base, mhdr = self.weibo_mobile.rstrip("/"), {"User-Agent": MOBILE_UA, "Referer": "https://m.weibo.cn/"}
        j = c.json(f"{base}/statuses/show?id={up.quote(wid)}", c.hdr({"User-Agent": MOBILE_UA, "Accept": "application/json, text/plain, */*", "Referer": f"{base}/detail/{wid}", "X-Requested-With": "XMLHttpRequest", "MWeibo-Pwa": "1"}, "weibo"), mb=3 << 20)
        if j.get("ok") != 1 or not isinstance(j.get("data"), dict): raise UpstreamError("weibo blocked")
        def _parse(st: dict[str, Any], depth: int = 0) -> dict[str, Any]:
            clean, author = strip_html(first(dig(st, "longText", "longTextContent"), st.get("text"))), (dig(st, "user", "screen_name") or "").strip()
            images, mi = collect_imgs(st.get("pics"), lambda p: (first(dig(p, "large", "url"), p.get("url")), 0, 0), mhdr), dig(st, "page_info", "media_info") or {}
            vurl = norm_https(first(*(mi.get(k) for k in ("mp4_720p_mp4", "stream_url_hd", "mp4_hd_url", "stream_url", "mp4_sd_url"))))
            dur, video = int(mi.get("duration") or 0) if vurl else 0, vid_obj(vurl, mhdr, int(mi.get("duration") or 0)) if vurl else None
            cover, rep_a, rep_t, full = images[0]["url"] if images else norm_https(dig(st, "page_info", "page_pic", "url") or ""), "", "", clean
            if depth < 1 and isinstance(st.get("retweeted_status"), dict):
                rep = _parse(st["retweeted_status"], depth + 1)
                rep_a, rep_t, images, cover = rep["author"], rep["summary"], images or rep["images"], cover or rep["cover_url"]
                full = f"{full}\n[转发 @{rep_a}]: {rep_t}".strip() if rep_t else full
                if not video and rep["video"]: video, dur = rep["video"], rep["duration_sec"]
            stats = fmt_stats([(st.get("attitudes_count"), "赞"), (st.get("comments_count"), "评"), (st.get("reposts_count"), "转")], f"{len(images)}图" if images else "", ((f"视频 {fmt_dur(dur)}" if dur else "视频") if video else ""), (st.get("region_name") or "").removeprefix("发布于 ").strip())
            pub = (st.get("created_at") or "").strip()
            try: pub = datetime.strptime(pub, "%a %b %d %H:%M:%S %z %Y").strftime("%Y-%m-%d")
            except ValueError: pub = pub[:10]
            cid = first(str(st.get("mid") or ""), str(st.get("id") or ""), str(st.get("bid") or ""), wid)
            return make_result("weibo", orig, canonical_url=f"https://weibo.com/detail/{cid}", title=f"{author} 的微博" if author else clip(collapse(clean), 48), author=author, published_at=pub, stats=stats, summary=clip(collapse(full), 320), raw_text=f"Weibo {cid}\nAuthor: {author} | {stats}\nPublished: {pub}\n\n{clip(full, 6000)}", cover_url=cover, cover_headers=mhdr, images=images, video=video, duration_sec=dur, repost_author=rep_a, repost_text=rep_t)
        res = _parse(j["data"])
        if not res["summary"] and not res["images"] and not res["video"]: raise UnsupportedError("empty weibo status")
        return res
    def _extract_kuaishou(self, orig: str, target: str, c: _Ctx, _: dict[str, Any]) -> dict[str, Any]:
        mhdr = {"User-Agent": MOBILE_UA, "Referer": "https://www.kuaishou.com/"}
        html_str = c.html(target, c.hdr(mhdr, "kuaishou"))
        def _find(n: Any, d: int = 0) -> dict[str, Any] | None:
            if d > 6 or n is None: return None
            if isinstance(n, dict): return n if ("caption" in n and any(k in n for k in ("mainMvUrls", "photoUrl", "ext_params"))) else next((f for v in n.values() if (f := _find(v, d + 1))), None)
            return next((f for v in n if (f := _find(v, d + 1))), None) if isinstance(n, list) else None
        if not (photo := _find(extract_js_json(html_str, "window.INIT_STATE") or extract_js_json(html_str, "window.__APOLLO_STATE__"))): raise UpstreamError("kuaishou photo not found")
        caption, author = collapse(str(photo.get("caption") or "")), first(photo.get("userName"), dig(photo, "user", "name"))
        pid = first(str(photo.get("photoId") or ""), str(photo.get("id") or ""), m.group(1) if (m := re.search(r"/(?:short-video|photo|fw/photo)/([0-9A-Za-z_-]+)", up.urlparse(target).path)) else "")
        dur, atlas = int(float(photo.get("duration") or 0) // 1000), dig(photo, "ext_params", "atlas") or {}
        cdn = first(*(atlas.get("cdn") or []), "tx2.a.kwimgs.com")
        images = collect_imgs(atlas.get("list"), lambda p: (f"https://{cdn}/{p.strip().lstrip('/')}" if isinstance(p, str) and p.strip() else "", 0, 0), mhdr)
        vurl = "" if images else norm_https(first(photo.get("photoUrl"), ((photo.get("mainMvUrls") or [{}])[0] or {}).get("url")))
        video = vid_obj(vurl, mhdr, dur) if vurl else None
        if not caption and not video and not images: raise UnsupportedError("empty kuaishou content")
        cover = norm_https(first(photo.get("coverUrl"), photo.get("headUrl"), ((photo.get("coverUrls") or [{}])[0] or {}).get("url"))) or (images[0]["url"] if images else "")
        stats = fmt_stats([(photo.get("viewCount"), "播放"), (photo.get("likeCount"), "赞")], f"图集 {len(images)}张" if images else (f"时长 {fmt_dur(dur)}" if dur else ""))
        return make_result("kuaishou", orig, canonical_url=f"https://www.kuaishou.com/short-video/{pid}" if pid else target, title=clip(caption, 60) or f"{author} 的快手作品", author=author, stats=stats, summary=clip(caption, 300), raw_text=f"Kuaishou {pid}\nAuthor: {author} | {stats}\n\n{caption}", cover_url=cover, cover_headers=mhdr, images=images, video=video, duration_sec=dur)
    def _extract_netease(self, orig: str, target: str, c: _Ctx, _: dict[str, Any]) -> dict[str, Any]:
        u = up.urlparse(target); frag_id = (up.parse_qs(u.fragment.split("?", 1)[-1]).get("id") or [""])[0] if "id=" in u.fragment else ""
        sid = first((up.parse_qs(u.query).get("id") or [""])[0], m.group(1) if (m := re.search(r"/song/(\d+)", u.path)) else "", frag_id)
        if not sid.isdigit(): raise UnsupportedError("netease song id not found")
        songs = c.json(f"{self.netease_api.rstrip('/')}/api/song/detail/?ids=[{sid}]", {"Referer": "https://music.163.com/"}, mb=1 << 20).get("songs") or []
        if not songs or not (songs[0].get("name") or "").strip(): raise UnsupportedError("netease song not found")
        sg, alb = songs[0], songs[0].get("album") or {}
        title, author, dur, cover = sg["name"].strip(), " / ".join(a["name"].strip() for a in (sg.get("artists") or []) if (a.get("name") or "").strip()), int((sg.get("duration") or 0) // 1000), norm_https(alb.get("picUrl", ""))
        stats = fmt_stats([], f"专辑: {alb['name'].strip()}" if alb.get("name") else "", f"时长 {fmt_dur(dur)}" if dur else "")
        return make_result("netease", orig, canonical_url=f"https://music.163.com/song?id={sid}", title=title, author=author, stats=stats, summary=f"{title} - {author} ({stats})" if stats else f"{title} - {author}", raw_text=f"Netease Cloud Music Song {sid}\nTitle: {title}\nArtist: {author}\n{stats}", cover_url=cover, images=[img_obj(cover)] if cover else [], duration_sec=dur)
    def _extract_twitter(self, orig: str, target: str, c: _Ctx, req: dict[str, Any]) -> dict[str, Any]:
        api_base = (req.get("twitter_api_base") or "").strip() or self.twitter_api
        if not (m := re.match(r"^/([^/]+)/status/(\d+)", up.urlparse(target).path)): raise UnsupportedError("invalid tweet url")
        user, tid, qpath = m.group(1), m.group(2), f"/{up.quote(m.group(1))}/status/{up.quote(m.group(2))}"
        tw_author = lambda nm, sn: f"{nm.strip()} (@{sn})" if nm and sn else (f"@{sn}" if sn else nm.strip())
        try:
            if not isinstance(tw := c.json(api_base.rstrip("/") + qpath, {"Accept": "application/json"}).get("tweet"), dict): raise UnsupportedError("empty fxtwitter response")
            au, text, art, quote, media = tw.get("author") or {}, (tw.get("text") or "").strip(), tw.get("article"), tw.get("quote") or {}, tw.get("media") or {}
            sn = (au.get("screen_name") or "").strip(); author = tw_author(au.get("name") or "", sn)
            raw_imgs = [(ph.get("url", ""), ph.get("width"), ph.get("height")) for ph in (media.get("photos") or dig(quote, "media", "photos") or [])]
            video, cover, dur, art_title = None, "", 0, ""
            if vids := media.get("videos") or []:
                v0 = vids[0]; cover = norm_https(v0.get("thumbnail_url", ""))
                if v0.get("url"): dur, video = int(v0.get("duration") or 0), vid_obj(v0["url"].strip(), None, v0.get("duration"), v0.get("width"), v0.get("height"))
            if isinstance(art, dict) and (art.get("title") or art.get("preview_text") or dig(art, "content", "blocks")):
                art_title = collapse(art.get("title") or "")
                if ab := "\n".join(b["text"].strip() for b in (dig(art, "content", "blocks") or []) if (b.get("text") or "").strip()) or (art.get("preview_text") or "").strip():
                    text = ab if (not text or text.lower().startswith(("https://x.com/i/article/", "https://twitter.com/i/article/", "https://t.co/"))) else f"{text}\n\n{ab}"
                raw_imgs.extend((first(mi.get("original_img_url"), mi.get("url")), mi.get("original_img_width"), mi.get("original_img_height")) for me in ([art.get("cover_media")] if art.get("cover_media") else []) + (art.get("media_entities") or []) if (mi := (me or {}).get("media_info") or {}))
            images = collect_imgs(raw_imgs, lambda t: t)
            if not text and not images and not video: raise UnsupportedError("empty tweet")
            qa, rep_t = quote.get("author") or {}, (quote.get("text") or "").strip()
            rep_a = (f"{qa.get('name', '')}(@{qa['screen_name']})" if qa.get("screen_name") else (qa.get("name") or "")) if rep_t else ""
            full = f"{text}\n[引用 {rep_a}]: {rep_t}".strip() if rep_t else text
            stats = " · ".join(x for x in ["长文" if art_title else "", *(f"{p}{fmt_num(tw[k], False)}{s}" for k, p, s in (("likes", "♥", ""), ("retweets", "RT ", ""), ("replies", "💬", ""), ("views", "", " views")) if tw.get(k, 0) > 0), f"附{len(images)}图" if images else ""] if x)
            title = art_title or f"{author} 的推文"
            return make_result("twitter", orig, canonical_url=f"https://x.com/{sn or user}/status/{tid}", title=title, author=author, published_at=tw.get("created_at") or "", stats=stats, summary=clip(collapse(full), 360), raw_text=f"X/Twitter Post by {author}\nTitle: {title}\nStats: {stats}\nDate: {tw.get('created_at', '')}\n\n{clip(full, 6500)}", cover_url=images[0]["url"] if images else cover, images=images, video=video, duration_sec=dur, repost_author=rep_a, repost_text=collapse(rep_t))
        except Exception as err:
            if (fb := self.twitter_fallback.rstrip("/")) and fb != api_base.rstrip("/"):
                try:
                    tw = c.json(fb + qpath, {"Accept": "application/json"})
                    if (tw.get("text") or "").strip() or (tw.get("mediaURLs") or []):
                        sn = tw.get("user_screen_name") or user; author = tw_author(tw.get("user_name") or "", sn)
                        is_vid = lambda u: ".mp4" in u.lower() or "video.twimg.com" in u.lower()
                        imgs, vurl = [img_obj(mu) for mu in (tw.get("mediaURLs") or []) if not is_vid(mu)], next((mu for mu in (tw.get("mediaURLs") or []) if is_vid(mu)), "")
                        stats = f"♥{fmt_num(tw.get('likes', 0), False)} · RT {fmt_num(tw.get('retweets', 0), False)} · 💬{fmt_num(tw.get('replies', 0), False)}"
                        return make_result("twitter", orig, canonical_url=f"https://x.com/{sn}/status/{tid}", title=f"{author} 的推文", author=author, published_at=tw.get("date") or "", stats=stats, summary=clip(collapse(tw.get("text", "")), 360), raw_text=f"X/Twitter Post by {author}\nStats: {stats}\nDate: {tw.get('date', '')}\n\n{tw.get('text', '')}", cover_url=imgs[0]["url"] if imgs else "", images=imgs, video=vid_obj(vurl) if vurl else None)
                except Exception: pass
            raise err

    # --- yt-dlp Fallback & Bounded Media ---
    @staticmethod
    def _ytdlp_info(target: str, proxy: str, ck: str, timeout: float, fmt: str = "") -> dict[str, Any]:
        validate_public_url(target, via_proxy=bool(proxy))
        opts = {
            "quiet": True, "no_warnings": True, "noplaylist": True, "skip_download": True,
            "socket_timeout": timeout, "allowed_protocols": ["http", "https"], "enable_file_urls": False,
        } | ({"format": fmt} if fmt else {}) | ({"proxy": proxy} if proxy else {}) | ({"http_headers": {"Cookie": ck}} if ck else {})
        _install_ytdlp_ssrf_hooks()
        prev_guard = getattr(_YTDLP_SSRF_GUARD, "active", False)
        prev_check_redir = getattr(_YTDLP_SSRF_GUARD, "check_redirect", False)
        prev_via_proxy = getattr(_YTDLP_SSRF_GUARD, "via_proxy", False)
        _YTDLP_SSRF_GUARD.active = not bool(proxy)
        _YTDLP_SSRF_GUARD.check_redirect = True
        _YTDLP_SSRF_GUARD.via_proxy = bool(proxy)
        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                orig_urlopen = getattr(ydl, "urlopen", None)
                if callable(orig_urlopen):
                    def _safe_urlopen(req: Any) -> Any:
                        req_url = getattr(req, "url", None) or getattr(req, "full_url", None) or (req if isinstance(req, str) else "")
                        if req_url:
                            validate_public_url(req_url, via_proxy=bool(proxy))
                        resp = orig_urlopen(req)
                        final_url = getattr(resp, "url", None) or (resp.geturl() if hasattr(resp, "geturl") else "")
                        if final_url:
                            validate_public_url(final_url, via_proxy=bool(proxy))
                        return resp
                    ydl.urlopen = _safe_urlopen  # type: ignore[method-assign]
                rd = getattr(ydl, "_request_director", None)
                orig_send = getattr(rd, "send", None) if rd is not None else None
                if callable(orig_send):
                    def _safe_send(req: Any) -> Any:
                        req_url = getattr(req, "url", None)
                        if req_url:
                            validate_public_url(req_url, via_proxy=bool(proxy))
                        resp = orig_send(req)
                        final_url = getattr(resp, "url", None)
                        if final_url:
                            validate_public_url(final_url, via_proxy=bool(proxy))
                        return resp
                    rd.send = _safe_send  # type: ignore[method-assign]
                info = ydl.extract_info(target, download=False)
        finally:
            _YTDLP_SSRF_GUARD.active = prev_guard
            _YTDLP_SSRF_GUARD.check_redirect = prev_check_redir
            _YTDLP_SSRF_GUARD.via_proxy = prev_via_proxy
        if not isinstance(info, dict): raise UnsupportedError("yt_dlp returned no info")
        if info_url := (info.get("url") or "").strip():
            validate_public_url(info_url, via_proxy=bool(proxy))
        return info
    @staticmethod
    def _is_direct_http_fmt(f: dict[str, Any]) -> bool:
        u = (f.get("url") or "").strip()
        if not u.startswith(("http://", "https://")):
            return False
        proto = (f.get("protocol") or "").lower()
        if proto and proto not in {"http", "https"}:
            return False
        low_path = (up.urlparse(u).path or "").lower()
        return not low_path.endswith((".m3u8", ".mpd"))

    @staticmethod
    def _fmt_size_est(f: dict[str, Any], dur: int) -> int:
        for k in ("filesize", "filesize_approx"):
            v = f.get(k)
            if isinstance(v, (int, float)) and v > 0:
                return int(v)
        tbr = f.get("tbr") or f.get("vbr") or f.get("abr") or 0
        if isinstance(tbr, (int, float)) and tbr > 0 and dur > 0:
            return int(tbr * 125.0 * dur)
        return 0

    @staticmethod
    def _vcodec_score(vc: Any) -> int:
        s = str(vc or "").lower()
        if s.startswith(("avc", "h264")): return 3
        if s.startswith(("hev", "hvc", "h265")): return 2
        return 1

    @classmethod
    def _pick_ytdlp_candidates(cls, info: dict[str, Any], max_b: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        dur = int(info.get("duration") or 0)
        fmts = [f for f in (info.get("formats") or []) if isinstance(f, dict) and cls._is_direct_http_fmt(f)]
        has_v = lambda f: str(f.get("vcodec") or "").lower() not in {"", "none"}
        has_a = lambda f: str(f.get("acodec") or "").lower() not in {"", "none"}
        muxed = [f for f in fmts if has_v(f) and has_a(f)]
        # Support single-URL extractors (no formats list or explicit muxed top-level url).
        if not muxed and cls._is_direct_http_fmt(info) and str(info.get("vcodec") or "").lower() != "none" and str(info.get("acodec") or "").lower() != "none":
            muxed = [info]
        def _mux_key(f: dict[str, Any]) -> tuple[Any, ...]:
            sz = cls._fmt_size_est(f, dur)
            fits = 1 if (sz == 0 or sz <= max_b) else 0
            is_mp4 = 1 if (f.get("ext") or "").lower() == "mp4" else 0
            vc = cls._vcodec_score(f.get("vcodec"))
            h = int(f.get("height") or 0)
            if fits:
                h_pref = (2, h) if 0 < h <= 720 else ((1, -h) if h > 720 else (0, 0))
            else:
                h_pref = (0, -(sz or (1 << 40)))
            return (fits, is_mp4, vc, h_pref, -(sz or 0))
        muxed.sort(key=_mux_key, reverse=True)

        dash_v = [f for f in fmts if has_v(f) and not has_a(f)]
        dash_a = [f for f in fmts if has_a(f) and not has_v(f)]
        def _aud_key(f: dict[str, Any]) -> tuple[Any, ...]:
            ext = (f.get("ext") or "").lower()
            ac = str(f.get("acodec") or "").lower()
            is_m4a = 1 if (ext in {"m4a", "mp4"} or ac.startswith(("mp4a", "aac"))) else 0
            sz = cls._fmt_size_est(f, dur)
            fits = 1 if (sz == 0 or sz <= max_b // 2) else 0
            return (fits, is_m4a, -(sz or int((f.get("abr") or f.get("tbr") or 0) * 1000) or (1 << 30)))
        dash_a.sort(key=_aud_key, reverse=True)

        a_reserve = cls._fmt_size_est(dash_a[0], dur) if dash_a else 0
        v_budget = max(max_b - a_reserve, max_b // 2)
        def _vid_key(f: dict[str, Any]) -> tuple[Any, ...]:
            sz = cls._fmt_size_est(f, dur)
            fits = 1 if (sz == 0 or sz <= v_budget) else 0
            is_mp4 = 1 if (f.get("ext") or "").lower() == "mp4" else 0
            vc = cls._vcodec_score(f.get("vcodec"))
            h = int(f.get("height") or 0)
            if fits:
                h_pref = (2, h) if 0 < h <= 720 else ((1, -h) if h > 720 else (0, 0))
            else:
                h_pref = (0, -(sz or (1 << 40)))
            return (fits, is_mp4, vc, h_pref, -(sz or 0))
        dash_v.sort(key=_vid_key, reverse=True)
        return muxed, dash_v, dash_a

    @staticmethod
    def _remux_streams_ffmpeg(vid_path: str, aud_path: str, out_path: str, timeout: float) -> None:
        if not FFMPEG_BIN:
            raise UpstreamError("ffmpeg unavailable for DASH remux")
        cmd = [
            FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y",
            "-i", vid_path, "-i", aud_path,
            "-map", "0:v:0", "-map", "1:a:0", "-c", "copy", "-movflags", "+faststart", out_path,
        ]
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=max(3.0, min(timeout, 25.0)), check=False)
        except (subprocess.TimeoutExpired, OSError) as exc:
            raise UpstreamError(f"ffmpeg remux failed: {exc}") from exc
        if proc.returncode != 0 or not os.path.exists(out_path) or os.path.getsize(out_path) <= 0:
            raise UpstreamError(f"ffmpeg remux rc={proc.returncode}: {(proc.stderr or '')[:160]}")

    @staticmethod
    def _validate_media_payload(ct: str, data: bytes = b"", file_path: str = "") -> None:
        if _is_non_media_ct(ct):
            raise UpstreamError(f"non-media content-type: {ct}")
        head = data[:512]
        if not head and file_path:
            try:
                with open(file_path, "rb") as rf:
                    head = rf.read(512)
            except OSError:
                head = b""
        if _looks_like_non_media_bytes(head):
            raise UpstreamError("non-media payload body")

    def _extract_ytdlp(self, orig: str, target: str, plat: str, c: _Ctx) -> dict[str, Any]:
        info = self._ytdlp_info(target, c.proxy, c.ck(plat), c.to)
        title, author, desc, dur = (info.get("title") or "").strip(), first(info.get("uploader"), info.get("channel")), collapse(info.get("description") or ""), int(info.get("duration") or 0)
        canon = info.get("webpage_url") or target
        ud = str(info.get("upload_date") or "")
        muxed, dash_v, dash_a = self._pick_ytdlp_candidates(info, DEFAULT_MAX_MEDIA_BYTES)
        video = None
        if muxed:
            best = muxed[0]
            vurl = (best.get("url") or "").strip()
            validate_public_url(vurl, via_proxy=bool(c.proxy))
            vhdr = best.get("http_headers") or info.get("http_headers")
            video = vid_obj(vurl, vhdr, dur, best.get("width") or info.get("width"), best.get("height") or info.get("height"))
        elif dash_v and dash_a and FFMPEG_BIN and canon.startswith(("http://", "https://")):
            validate_public_url(canon, via_proxy=bool(c.proxy))
            video = vid_obj(canon, {"X-Sidecar-Fetch": "1"}, dur, dash_v[0].get("width") or info.get("width"), dash_v[0].get("height") or info.get("height"))
        stats = fmt_stats(
            [(info.get("view_count"), "播放" if plat in {"bilibili", "douyin", "xiaohongshu", "kuaishou", "weibo"} else " views"),
             (info.get("like_count"), "赞" if plat in {"bilibili", "douyin", "xiaohongshu", "kuaishou", "weibo"} else " likes"),
             (info.get("comment_count"), "评" if plat in {"bilibili", "douyin", "xiaohongshu", "kuaishou", "weibo"} else " comments")],
            f"时长 {fmt_dur(dur)}" if dur > 0 else "",
            cn=plat in {"bilibili", "douyin", "xiaohongshu", "kuaishou", "weibo"},
        )
        bvid = ""
        if plat == "bilibili" and (bm := RE_BVID.search(canon) or RE_BVID.search(target)):
            bvid = bm.group(0)
        return make_result(
            plat, orig, canonical_url=canon, title=title, author=author, stats=stats,
            published_at=f"{ud[:4]}-{ud[4:6]}-{ud[6:8]}" if len(ud) == 8 else "", duration_sec=dur,
            summary=clip(desc or title, 300),
            raw_text=raw_doc(f"{plat} {title}", f"Author: {author}" if author else "", f"Stats: {stats}" if stats else "", f"\n{clip(desc, 6000)}" if desc else ""),
            cover_url=norm_https(info.get("thumbnail") or ""), video=video, bvid=bvid,
        )

    def fetch_media(self, req: dict[str, Any], out_path: str = "") -> tuple[bytes, str, str]:
        kind, max_b = (req.get("kind") or "video").strip().lower(), mb if (mb := int(req.get("max_bytes") or DEFAULT_MAX_MEDIA_BYTES)) > 0 else DEFAULT_MAX_MEDIA_BYTES
        req_to = float(req.get("timeout_sec") or 45.0)
        c = _Ctx(req_to, (req.get("proxy_url") or "").strip(), req.get("cookies") if isinstance(req.get("cookies"), dict) else {})
        bvid, cid, url = (req.get("bvid") or "").strip(), int(req.get("cid") or 0), (req.get("url") or "").strip()
        if bvid: return self._fetch_bili_media(kind, bvid, cid, max_b, c, out_path=out_path)
        if not url: raise UnsupportedError("missing url or bvid+cid")
        raw_hdrs = dict(req.get("headers") or {})
        clean_hdrs = _strip_internal_hdrs(raw_hdrs)
        if _has_sidecar_fetch_hint(raw_hdrs, url) and yt_dlp is not None:
            return self._fetch_ytdlp_media(kind, url, max_b, c, c.ck(detect_platform(url)), out_path=out_path)
        try:
            data, rh, _ = http_fetch(url, clean_hdrs, c.rem(45.0), max_b, c.proxy, binary=True, out_path=out_path)
            ct = rh.get("content-type", "").split(";")[0].strip().lower()
            self._validate_media_payload(ct, data=data, file_path=out_path)
            base = up.urlparse(url).path.rsplit("/", 1)[-1]
            return data, ct if ct.startswith(("video/", "audio/")) else ("audio/mp4" if kind == "audio" else "video/mp4"), re.sub(r"[^A-Za-z0-9._-]", "_", base)[:64] if "." in base else f"media.{'m4a' if kind == 'audio' else 'mp4'}"
        except (MediaTooLargeError, SSRFBlockedError): raise
        except Exception:
            if yt_dlp is not None and c.rem() > 3.0: return self._fetch_ytdlp_media(kind, url, max_b, c, c.ck(detect_platform(url)), out_path=out_path)
            raise

    def _fetch_bili_media(self, kind: str, bvid: str, cid: int, max_b: int, c: _Ctx, out_path: str = "") -> tuple[bytes, str, str]:
        base_hdr = c.hdr({"Referer": f"https://www.bilibili.com/video/{bvid}/", "Origin": "https://www.bilibili.com"}, "bilibili")
        if cid <= 0 and (cid := int(dig(c.json(f"{self.bili_api}/x/web-interface/view?bvid={up.quote(bvid)}", base_hdr, 8.0), "data", "cid") or 0)) <= 0: raise UnsupportedError("bilibili cid not found")
        mk, gck = self._bili_session(base_hdr, c)
        hdr, cdn_hdr = c.hdr(base_hdr, ck=merge_bili_cookie(c.ck("bilibili"), gck)), BILI_REF | {"Origin": "https://www.bilibili.com", "User-Agent": BROWSER_UA}
        play = lambda p: f"{self.bili_api}/x/player/wbi/playurl?{sign_wbi_params(p, mk)}" if mk else f"{self.bili_api}/x/player/playurl?{up.urlencode(p)}"
        safe_bv, clean_urls = re.sub(r"[^A-Za-z0-9_-]", "", bvid), lambda xs: [x.strip() for x in xs if isinstance(x, str) and x.strip()]
        def _dl(cands: list[str], stop_large: bool, limit_b: int = max_b, dest_path: str = "") -> tuple[bytes | None, bool, Exception | None]:
            last_err: Exception | None = None
            for u in cands:
                try:
                    data, rh, _ = http_fetch(u, cdn_hdr, c.rem(45.0), limit_b, c.proxy, binary=True, out_path=dest_path)
                    ct = rh.get("content-type", "").split(";")[0].strip().lower()
                    self._validate_media_payload(ct, data=data, file_path=dest_path)
                    return data, False, None
                except SSRFBlockedError:
                    raise
                except MediaTooLargeError:
                    if stop_large: raise
                    return None, True, None
                except Exception as exc: last_err = exc
            return None, False, last_err
        if kind == "audio":
            if auds := dig(c.json(play({"bvid": bvid, "cid": cid, "fnval": 16, "fnver": 0, "fourk": 0, "try_look": 1}), hdr), "data", "dash", "audio") or []:
                auds.sort(key=lambda a: int(a.get("bandwidth") or (1 << 30)))
                data, _, err = _dl(clean_urls([auds[0].get("baseUrl"), auds[0].get("base_url")] + (auds[0].get("backupUrl") or [])), True, dest_path=out_path)
                if data is not None: return data, "audio/mp4", f"{safe_bv or 'audio'}.m4a"
                raise err or UpstreamError("no audio url")
            last: Exception = UpstreamError("no bilibili audio stream")
        else:
            saw_large, seen, last = False, set(), UpstreamError("no bilibili mp4 stream")
            for plat, qn, hq in (("html5", 64, 1), ("html5", 32, 0), ("html5", 16, 0), ("pc", 32, 0), ("pc", 16, 0)):
                try: durl = dig(c.json(play({"bvid": bvid, "cid": cid, "qn": qn, "fnval": 1, "fnver": 0, "fourk": 0, "platform": plat} | ({"high_quality": 1} if hq else {})), hdr, mb=1 << 20), "data", "durl") or []
                except SSRFBlockedError: raise
                except Exception as exc: last = exc; continue
                if not durl or (int(durl[0].get("size") or 0) > max_b and (saw_large := True)): continue
                cands = clean_urls([durl[0].get("url")] + (durl[0].get("backup_url") or []))
                if not cands or cands[0] in seen: continue
                seen.add(cands[0]); data, too_big, err = _dl(cands, False, dest_path=out_path)
                if data is not None: return data, "video/mp4", f"{safe_bv or 'video'}.mp4"
                saw_large, last = saw_large or too_big, err or last
            # DASH fallback (H.264/HEVC video + AAC audio remuxed locally via ffmpeg -c copy) when durl fails or only oversized tiers exist.
            if FFMPEG_BIN and c.rem() > 4.0 and max_b >= (64 << 10):
                try:
                    dj = c.json(play({"bvid": bvid, "cid": cid, "fnval": 16, "fnver": 0, "fourk": 0, "try_look": 1}), hdr, mb=1 << 20)
                    dash = dig(dj, "data", "dash") or {}
                    dvids = [v for v in (dash.get("video") or []) if isinstance(v, dict)]
                    dauds = [a for a in (dash.get("audio") or []) if isinstance(a, dict)]
                    ddur = float(dash.get("duration") or dig(dj, "data", "timelength") or 0)
                    if ddur > 36000: ddur /= 1000.0
                    if dvids and dauds:
                        dauds.sort(key=lambda a: int(a.get("bandwidth") or (1 << 30)))
                        best_a = dauds[0]
                        a_est = int(int(best_a.get("bandwidth") or 0) * ddur / 8) if ddur > 0 else 0
                        v_budget = max(max_b - a_est - (256 << 10), max_b // 2)
                        def _bv_key(v: dict[str, Any]) -> tuple[Any, ...]:
                            bw = int(v.get("bandwidth") or 0)
                            est = int(bw * ddur / 8) if ddur > 0 else 0
                            fits = 1 if (est == 0 or est <= v_budget) else 0
                            vc = self._vcodec_score(v.get("codecs"))
                            h = int(v.get("height") or 0)
                            return (fits, vc, 1 if 0 < h <= 720 else 0, h if fits else -(est or bw))
                        dvids.sort(key=_bv_key, reverse=True)
                        a_urls = clean_urls([best_a.get("baseUrl"), best_a.get("base_url")] + (best_a.get("backupUrl") or []))
                        if a_urls:
                            with tempfile.TemporaryDirectory(prefix="ffbili_") as td:
                                ap = os.path.join(td, "a.m4s")
                                vp = os.path.join(td, "v.m4s")
                                mp = out_path or os.path.join(td, "out.mp4")
                                a_ok, a_big, _ = _dl(a_urls, False, limit_b=max_b // 2, dest_path=ap)
                                if a_ok is not None:
                                    a_sz = os.path.getsize(ap)
                                    rem_b = max_b - a_sz
                                    for dv in dvids[:3]:
                                        v_urls = clean_urls([dv.get("baseUrl"), dv.get("base_url")] + (dv.get("backupUrl") or []))
                                        if not v_urls or rem_b <= 0:
                                            continue
                                        v_ok, v_big, _ = _dl(v_urls, False, limit_b=rem_b, dest_path=vp)
                                        if v_big:
                                            saw_large = True
                                            continue
                                        if v_ok is not None:
                                            self._remux_streams_ffmpeg(vp, ap, mp, c.rem(20.0))
                                            if os.path.getsize(mp) > max_b:
                                                saw_large = True
                                                continue
                                            if out_path:
                                                return b"", "video/mp4", f"{safe_bv or 'video'}.mp4"
                                            with open(mp, "rb") as mf:
                                                return mf.read(), "video/mp4", f"{safe_bv or 'video'}.mp4"
                                elif a_big:
                                    saw_large = True
                except SSRFBlockedError:
                    raise
                except Exception as exc:
                    last = exc if last is None else last
            if saw_large: raise MediaTooLargeError("media exceeds max_bytes")
        if yt_dlp is not None: return self._fetch_ytdlp_media(kind, f"https://www.bilibili.com/video/{bvid}", max_b, c, c.ck("bilibili"), out_path=out_path)
        raise last

    def _fetch_ytdlp_media(self, kind: str, url: str, max_b: int, c: _Ctx, ck: str, out_path: str = "") -> tuple[bytes, str, str]:
        info = self._ytdlp_info(url, c.proxy, ck, c.rem(15.0))
        top_hdrs = dict(info.get("http_headers") or {})
        def _dl_fmt(f: dict[str, Any], limit_b: int, dest_path: str = "") -> tuple[bytes, str]:
            u = (f.get("url") or "").strip()
            if not u:
                raise UpstreamError("yt_dlp format missing url")
            fh = _strip_internal_hdrs(dict(f.get("http_headers") or top_hdrs))
            data, rh, _ = http_fetch(u, fh, c.rem(45.0), limit_b, c.proxy, binary=True, out_path=dest_path)
            ct = rh.get("content-type", "").split(";")[0].strip().lower()
            self._validate_media_payload(ct, data=data, file_path=dest_path)
            return data, ct
        muxed, dash_v, dash_a = self._pick_ytdlp_candidates(info, max_b)
        if kind == "audio":
            cands = dash_a or muxed
            if not cands:
                raise UpstreamError("yt_dlp resolved no audio format")
            saw_large = False
            last_err: Exception | None = None
            for f in cands[:3]:
                try:
                    data, _ = _dl_fmt(f, max_b, dest_path=out_path)
                    return data, "audio/mp4", "media.m4a"
                except SSRFBlockedError:
                    raise
                except MediaTooLargeError:
                    saw_large = True
                except Exception as exc:
                    last_err = exc
            if saw_large:
                raise MediaTooLargeError("media exceeds max_bytes")
            raise last_err or UpstreamError("yt_dlp audio fetch failed")

        saw_large = False
        last_err = None
        for f in muxed[:3]:
            try:
                data, ct = _dl_fmt(f, max_b, dest_path=out_path)
                return data, ct if ct.startswith("video/") else "video/mp4", "media.mp4"
            except SSRFBlockedError:
                raise
            except MediaTooLargeError:
                saw_large = True
            except Exception as exc:
                last_err = exc
        if dash_v and dash_a and FFMPEG_BIN and c.rem() > 4.0:
            with tempfile.TemporaryDirectory(prefix="ffdash_") as td:
                ap = os.path.join(td, "a.m4s")
                vp = os.path.join(td, "v.m4s")
                mp = out_path or os.path.join(td, "out.mp4")
                a_ok = False
                for af in dash_a[:2]:
                    try:
                        _dl_fmt(af, max_b // 2, dest_path=ap)
                        a_ok = True
                        break
                    except SSRFBlockedError:
                        raise
                    except MediaTooLargeError:
                        saw_large = True
                    except Exception as exc:
                        last_err = exc
                if a_ok:
                    rem_b = max_b - os.path.getsize(ap)
                    for vf in dash_v[:3]:
                        if rem_b <= 0:
                            saw_large = True
                            break
                        try:
                            _dl_fmt(vf, rem_b, dest_path=vp)
                            self._remux_streams_ffmpeg(vp, ap, mp, c.rem(20.0))
                            if os.path.getsize(mp) > max_b:
                                saw_large = True
                                continue
                            if out_path:
                                return b"", "video/mp4", "media.mp4"
                            with open(mp, "rb") as mf:
                                return mf.read(), "video/mp4", "media.mp4"
                        except SSRFBlockedError:
                            raise
                        except MediaTooLargeError:
                            saw_large = True
                        except Exception as exc:
                            last_err = exc
        if saw_large:
            raise MediaTooLargeError("media exceeds max_bytes")
        raise last_err or UpstreamError("yt_dlp resolved no playable video format")

    # --- Video & Animated Image Storyboard + Audio Extraction ---
    @staticmethod
    def _load_badge_font(size: int) -> Any:
        if ImageFont is None: return None
        try: return ImageFont.load_default(size=size)
        except TypeError: return ImageFont.load_default()

    @classmethod
    def _compose_storyboard_pil(cls, frames: list[tuple[Any, str]], max_dim: int) -> tuple[bytes, int, int]:
        n = len(frames)
        cols = 1 if n <= 1 else (3 if (n == 3 or n >= 5) else 2)
        rows = (n + cols - 1) // cols
        pad = 4 if n > 1 else 0
        src_w, src_h = frames[0][0].size
        max_tw = max((max_dim - pad * (cols + 1)) // cols, 32)
        max_th = max((max_dim - pad * (rows + 1)) // rows, 32)
        scale = min(1.0, max_tw / max(src_w, 1), max_th / max(src_h, 1))
        tw, th = max(1, int(round(src_w * scale))), max(1, int(round(src_h * scale)))
        out_w, out_h = cols * tw + (cols + 1) * pad, rows * th + (rows + 1) * pad
        canvas = Image.new("RGB", (out_w, out_h), (238, 240, 244))
        draw = ImageDraw.Draw(canvas, "RGBA")
        font = cls._load_badge_font(15 if tw >= 320 else 12)
        for idx, (im, lbl) in enumerate(frames):
            r, c = divmod(idx, cols)
            x0, y0 = pad + c * (tw + pad), pad + r * (th + pad)
            if im.mode == "RGB":
                tile = im if im.size == (tw, th) else im.resize((tw, th), Image.Resampling.BILINEAR)
                canvas.paste(tile, (x0, y0))
            else:
                rgba = im if im.mode == "RGBA" else im.convert("RGBA")
                if rgba.size != (tw, th):
                    rgba = rgba.resize((tw, th), Image.Resampling.BILINEAR)
                tile = Image.new("RGB", (tw, th), (248, 249, 251))
                tile.paste(rgba, (0, 0), rgba)
                canvas.paste(tile, (x0, y0))
            if n > 1:
                draw.rectangle([x0, y0, x0 + tw - 1, y0 + th - 1], outline=(195, 200, 210, 255), width=1)
            if lbl and tw >= 80 and th >= 48:
                tb = draw.textbbox((0, 0), lbl, font=font)
                bw, bh = (tb[2] - tb[0]) + 10, (tb[3] - tb[1]) + 6
                draw.rectangle([x0 + 4, y0 + 4, x0 + 4 + bw, y0 + 4 + bh], fill=(15, 18, 24, 200))
                draw.text((x0 + 9 - tb[0], y0 + 7 - tb[1]), lbl, fill=(255, 255, 255, 255), font=font)
        buf = io.BytesIO()
        canvas.save(buf, format="JPEG", quality=85)
        return buf.getvalue(), out_w, out_h

    @staticmethod
    def _ffprobe_info(path: str, timeout: float = 12.0) -> tuple[float, int, int, bool]:
        if not FFPROBE_BIN: return 0.0, 0, 0, False
        try:
            proc = subprocess.run(
                [FFPROBE_BIN, "-v", "error", "-probesize", "2000000", "-analyzeduration", "2000000",
                 "-print_format", "json", "-show_format", "-show_streams", path],
                capture_output=True, text=True, timeout=max(2.0, min(timeout, 15.0)), check=False,
            )
        except (subprocess.TimeoutExpired, OSError):
            return 0.0, 0, 0, False
        if proc.returncode != 0 or not proc.stdout: return 0.0, 0, 0, False
        try: data = json.loads(proc.stdout)
        except Exception: return 0.0, 0, 0, False
        dur = float(dig(data, "format", "duration") or 0.0)
        w = h = 0
        has_audio = False
        for st in data.get("streams") or []:
            ct = (st.get("codec_type") or "").lower()
            if ct == "video" and w == 0:
                w, h = int(st.get("width") or 0), int(st.get("height") or 0)
                if dur <= 0:
                    try: dur = float(st.get("duration") or 0.0)
                    except (TypeError, ValueError): pass
            elif ct == "audio":
                has_audio = True
        return max(0.0, dur), w, h, has_audio

    def _analyze_video_file(self, in_path: str, td: str, opts: dict[str, Any], deadline: float) -> dict[str, Any]:
        raw_mf = opts.get("max_frames")
        audio_only = raw_mf is not None and int(raw_mf) == 0
        max_frames = 0 if audio_only else max(1, min(int(raw_mf or 6), 9))
        max_dim = max(256, min(int(opts.get("max_dim") or 1280), 1920))
        start_sec = max(0.0, float(opts.get("start_sec") or 0.0))
        end_sec = max(0.0, float(opts.get("end_sec") or 0.0))
        extract_audio = bool(opts.get("extract_audio", True))
        max_audio_dur = max(10, min(int(opts.get("max_audio_duration_sec") or 180), 600))
        ret_indiv = bool(opts.get("return_individual_frames", False))
        skip_storyboard = bool(opts.get("skip_storyboard", False)) and ret_indiv
        rem = lambda cap: max(1.5, min(cap, deadline - time.monotonic()))

        dur, w, h, has_audio = self._ffprobe_info(in_path, rem(12.0))
        t0 = min(start_sec, max(0.0, dur - 0.1)) if dur > 0 else start_sec
        t1 = min(end_sec, dur) if (end_sec > 0 and dur > 0) else (end_sec if end_sec > 0 else dur)
        if t1 <= t0: t1 = dur if dur > t0 else t0
        span = max(0.0, t1 - t0)

        audio_proc_lock = threading.Lock()
        audio_proc: list[subprocess.Popen[bytes] | None] = [None]
        audio_cancel = threading.Event()

        def _kill_audio_proc() -> None:
            audio_cancel.set()
            with audio_proc_lock:
                p = audio_proc[0]
            if p is not None:
                try:
                    p.kill()
                except OSError:
                    pass

        def _extract_audio() -> tuple[str, str]:
            if not (extract_audio and has_audio and (dur <= max_audio_dur or (end_sec > start_sec and span <= max_audio_dur))):
                return "", ""
            if deadline - time.monotonic() < 1.5 or audio_cancel.is_set():
                return "", ""
            aud_path = os.path.join(td, "audio.m4a")
            acmd = [FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-threads", "2", "-y"]
            if t0 > 0: acmd += ["-ss", f"{t0:.2f}"]
            acmd += ["-i", in_path, "-t", str(min(max_audio_dur, int(span) + 2) if span > 0 else max_audio_dur), "-vn", "-ac", "1", "-ar", "16000", "-c:a", "aac", "-b:a", "32k", aud_path]
            proc: subprocess.Popen[bytes] | None = None
            try:
                with audio_proc_lock:
                    if audio_cancel.is_set():
                        return "", ""
                    proc = subprocess.Popen(acmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                    audio_proc[0] = proc
                proc.communicate(timeout=rem(18.0))
            except (subprocess.TimeoutExpired, OSError):
                if proc is not None:
                    try: proc.kill()
                    except OSError: pass
                    try: proc.communicate(timeout=2.0)
                    except Exception: pass
                return "", ""
            finally:
                if proc is not None and proc.poll() is None:
                    try: proc.kill()
                    except OSError: pass
                    try: proc.wait(timeout=2.0)
                    except Exception: pass
                with audio_proc_lock:
                    audio_proc[0] = None
            if proc.returncode == 0 and os.path.exists(aud_path) and 0 < os.path.getsize(aud_path) <= (6 << 20):
                with open(aud_path, "rb") as af:
                    return base64.b64encode(af.read()).decode("ascii"), "audio.m4a"
            return "", ""

        audio_fut = _WORKERS.submit(_extract_audio)
        completed_ok = False
        try:
            extracted: list[tuple[bytes, float]] = []
            if not audio_only:
                n_frames = max_frames
                if raw_mf is None:
                    n_frames = 4 if span <= 8 else (6 if span <= 90 else 9)
                if span <= 0.3:
                    timestamps = [t0]
                elif n_frames == 1:
                    timestamps = [round(t0 + span * 0.5, 2)]
                else:
                    timestamps = [round(t0 + span * (0.06 + 0.88 * i / (n_frames - 1)), 2) for i in range(n_frames)]

                tile_cap = max(320, min(960 if ret_indiv else max_dim // (2 if len(timestamps) <= 4 else 3) + 64, max_dim))
                scale_vf = f"scale='min({tile_cap},iw)':'min({tile_cap},ih)':force_original_aspect_ratio=decrease"
                # Chunk into groups of <=4 inputs with -threads 1 per input decoder to cap peak RAM on 4K H.265/AV1.
                out_paths: list[tuple[str, float]] = []
                for chunk_start in range(0, len(timestamps), 4):
                    if deadline - time.monotonic() <= 1.0:
                        break
                    chunk_ts = timestamps[chunk_start : chunk_start + 4]
                    batch_cmd = [FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y"]
                    for ts in chunk_ts:
                        batch_cmd += ["-threads", "1"]
                        if ts > 0: batch_cmd += ["-ss", f"{ts:.2f}"]
                        batch_cmd += ["-i", in_path]
                    for local_idx, ts in enumerate(chunk_ts):
                        out_jpg = os.path.join(td, f"f_{chunk_start + local_idx}.jpg")
                        out_paths.append((out_jpg, ts))
                        batch_cmd += ["-map", f"{local_idx}:v:0", "-frames:v", "1", "-vf", scale_vf, "-q:v", "4", out_jpg]
                    try:
                        subprocess.run(batch_cmd, capture_output=True, timeout=rem(15.0), check=False)
                    except (subprocess.TimeoutExpired, OSError):
                        pass
                for out_jpg, ts in out_paths:
                    if os.path.exists(out_jpg) and os.path.getsize(out_jpg) > 0:
                        with open(out_jpg, "rb") as ff: extracted.append((ff.read(), ts))
                if not extracted and deadline - time.monotonic() > 1.5:
                    out_jpg = os.path.join(td, "f_fallback.jpg")
                    try:
                        proc = subprocess.run([FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-threads", "1", "-y", "-i", in_path, "-frames:v", "1", "-vf", scale_vf, "-q:v", "4", out_jpg], capture_output=True, timeout=rem(12.0), check=False)
                    except (subprocess.TimeoutExpired, OSError):
                        proc = None
                    if proc is not None and proc.returncode == 0 and os.path.exists(out_jpg) and os.path.getsize(out_jpg) > 0:
                        with open(out_jpg, "rb") as ff: extracted.append((ff.read(), t0))
                if not extracted:
                    raise UnsupportedError("failed to extract any video frames")

            sb_bytes, sb_w, sb_h = b"", w, h
            if extracted and not skip_storyboard:
                sb_bytes = extracted[0][0]
                if Image is not None:
                    pil_frames = []
                    for idx, (fb, ts) in enumerate(extracted):
                        with Image.open(io.BytesIO(fb)) as im:
                            im.load()
                            if w == 0: w, h = im.size
                            pil_frames.append((im.copy(), f"#{idx + 1} {fmt_dur(int(round(ts)))}"))
                    sb_bytes, sb_w, sb_h = self._compose_storyboard_pil(pil_frames, max_dim)

            audio_b64, audio_fname = audio_fut.result()
            res: dict[str, Any] = {
                "width": sb_w, "height": sb_h, "video_width": w, "video_height": h,
                "duration_ms": int(round(dur * 1000)), "has_audio": has_audio,
                "frame_count": len(extracted), "frame_timestamps_sec": [ts for _, ts in extracted],
                "storyboard_b64": base64.b64encode(sb_bytes).decode("ascii") if sb_bytes else "",
                "audio_b64": audio_b64, "audio_filename": audio_fname,
            }
            if ret_indiv:
                res["frames_b64"] = [base64.b64encode(fb).decode("ascii") for fb, _ in extracted]
            completed_ok = True
            return res
        finally:
            if not completed_ok:
                _kill_audio_proc()
            try:
                audio_fut.result(timeout=max(0.5, min(20.0, deadline - time.monotonic() + 1.0)) if completed_ok else 3.0)
            except Exception:
                _kill_audio_proc()
                try:
                    audio_fut.result(timeout=3.0)
                except Exception:
                    pass

    def analyze_video_bytes(self, raw: bytes, opts: dict[str, Any]) -> dict[str, Any]:
        if not FFMPEG_BIN: raise UnsupportedError("ffmpeg not installed in sidecar")
        if not raw: raise UnsupportedError("empty video payload")
        if len(raw) > MAX_UPLOAD_BYTES: raise MediaTooLargeError("video exceeds max_bytes")
        deadline = time.monotonic() + max(3.0, min(float(opts.get("timeout_sec") or 45.0), 90.0))
        with _MEDIA_SEM, tempfile.TemporaryDirectory(prefix="ffvid_") as td:
            in_path = os.path.join(td, "in.mp4")
            with open(in_path, "wb") as f: f.write(raw)
            return self._analyze_video_file(in_path, td, opts, deadline)

    def analyze_video_stream(self, rfile: Any, cl: int, opts: dict[str, Any]) -> dict[str, Any]:
        if not FFMPEG_BIN: raise UnsupportedError("ffmpeg not installed in sidecar")
        if cl <= 0: raise UnsupportedError("empty video payload")
        if cl > MAX_UPLOAD_BYTES: raise MediaTooLargeError("video exceeds max_bytes")
        deadline = time.monotonic() + max(3.0, min(float(opts.get("timeout_sec") or 45.0), 90.0))
        with tempfile.TemporaryDirectory(prefix="ffvid_") as td:
            in_path = os.path.join(td, "in.mp4")
            rem_bytes = cl
            with open(in_path, "wb") as f:
                while rem_bytes > 0:
                    chunk = rfile.read(min(65536, rem_bytes))
                    if not chunk:
                        break
                    f.write(chunk)
                    rem_bytes -= len(chunk)
            if rem_bytes > 0:
                raise UnsupportedError("truncated video upload")
            with _MEDIA_SEM:
                return self._analyze_video_file(in_path, td, opts, deadline)

    def analyze_video_req(self, req: dict[str, Any]) -> dict[str, Any]:
        if not FFMPEG_BIN: raise UnsupportedError("ffmpeg not installed in sidecar")
        req_to = max(3.0, min(float(req.get("timeout_sec") or 45.0), 90.0))
        deadline = time.monotonic() + req_to
        max_b = mb if (mb := int(req.get("max_bytes") or DEFAULT_MAX_MEDIA_BYTES)) > 0 else DEFAULT_MAX_MEDIA_BYTES
        # Stream both Bilibili and direct URL downloads straight to /tmp file to avoid 25-50 MiB RAM peaks.
        with tempfile.TemporaryDirectory(prefix="ffvid_") as td:
            in_path = os.path.join(td, "in.mp4")
            self.fetch_media(req | {"kind": "video", "max_bytes": max_b, "timeout_sec": req_to}, out_path=in_path)
            with _MEDIA_SEM:
                return self._analyze_video_file(in_path, td, req, deadline)

    def analyze_animated_bytes(self, raw: bytes, opts: dict[str, Any]) -> dict[str, Any]:
        if Image is None: raise UnsupportedError("pillow not installed in sidecar")
        if not raw: raise UnsupportedError("empty image payload")
        if len(raw) > MAX_ANIMATED_BYTES: raise MediaTooLargeError("image exceeds 16 MiB")
        max_frames = max(1, min(int(opts.get("max_frames") or 6), 9))
        max_dim = max(256, min(int(opts.get("max_dim") or 1280), 1920))
        with _MEDIA_SEM, Image.open(io.BytesIO(raw)) as im:
            total_frames = getattr(im, "n_frames", 1)
            if total_frames <= 1:
                rgb = im.convert("RGB")
                rgb.thumbnail((max_dim, max_dim))
                buf = io.BytesIO(); rgb.save(buf, format="JPEG", quality=85)
                return {"width": rgb.width, "height": rgb.height, "frame_count": 1, "duration_ms": 0, "is_animated": False, "storyboard_b64": base64.b64encode(buf.getvalue()).decode("ascii")}
            scan_n = min(total_frames, 240)
            target_n = min(scan_n, max_frames)
            cands = {0} if target_n == 1 else {int(k * (scan_n - 1) / (target_n - 1)) for k in range(target_n)}
            cols = 1 if target_n <= 1 else (3 if (target_n == 3 or target_n >= 5) else 2)
            tile_cap = max(240, max_dim // cols + 32)
            sampled: list[tuple[Any, int]] = []
            cur_ms = 0
            for i in range(scan_n):
                im.seek(i)
                dur = int(im.info.get("duration") or 100)
                if dur <= 10: dur = 100
                if i in cands:
                    fr = im.convert("RGBA")
                    if fr.width > tile_cap or fr.height > tile_cap:
                        fr.thumbnail((tile_cap, tile_cap), Image.Resampling.BILINEAR)
                    sampled.append((fr, cur_ms))
                cur_ms += dur
            pil_frames = [(fr, f"#{i + 1} {ms / 1000.0:.1f}s") for i, (fr, ms) in enumerate(sampled)]
            sb_bytes, sb_w, sb_h = self._compose_storyboard_pil(pil_frames, max_dim)
            return {
                "width": sb_w, "height": sb_h, "frame_count": len(pil_frames), "duration_ms": cur_ms,
                "is_animated": True, "storyboard_b64": base64.b64encode(sb_bytes).decode("ascii"),
            }


class SidecarHTTPServer(http.server.ThreadingHTTPServer):
    allow_reuse_address, daemon_threads = True, True
    def __init__(self, addr: tuple[str, int], extractor: Extractor | None = None, quiet: bool = False):
        self.extractor, self.quiet_logs = extractor or Extractor(), quiet
        self.extractor.quiet_logs = quiet
        super().__init__(addr, SidecarHandler)

class SidecarHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 75.0
    def log_message(self, fmt: str, *args: Any) -> None:
        if getattr(self.server, "quiet_logs", False): return
        if getattr(self, "path", "").split("?", 1)[0] == "/healthz" and len(args) >= 2 and str(args[1]) == "200":
            return
        super().log_message(fmt, *args)
    def _send(self, code: int, data: bytes, ct: str, extra: dict[str, str] | None = None) -> None:
        try:
            self.send_response(code); self.send_header("Content-Type", ct); self.send_header("Content-Length", str(len(data)))
            if getattr(self, "close_connection", False):
                self.send_header("Connection", "close")
            for k, v in (extra or {}).items(): self.send_header(k, v)
            self.end_headers(); self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def _json(self, code: int, payload: dict[str, Any]) -> None: self._send(code, json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")
    def do_GET(self) -> None:
        if up.urlparse(self.path).path == "/healthz":
            self._json(200, {"ok": True, "yt_dlp": yt_dlp is not None, "ffmpeg": bool(FFMPEG_BIN), "pillow": Image is not None})
        else:
            self._json(404, {"error": "not found"})
    def _parse_query_opts(self, query: str) -> dict[str, Any]:
        qs = up.parse_qs(query)
        g = lambda k: (qs.get(k) or [""])[0].strip()
        opts: dict[str, Any] = {}
        for k in ("max_frames", "max_dim", "max_audio_duration_sec", "timeout_sec"):
            if (v := g(k)).isdigit(): opts[k] = int(v)
        for k in ("start_sec", "end_sec"):
            if v := g(k):
                try: opts[k] = float(v)
                except ValueError: pass
        for k in ("extract_audio", "return_individual_frames", "skip_storyboard"):
            if v := g(k).lower(): opts[k] = v in {"1", "true", "yes"}
        return opts
    def do_POST(self) -> None:
        parsed = up.urlparse(self.path)
        path = parsed.path
        if path not in {"/extract", "/media", "/analyze-video", "/analyze-animated"}:
            self.close_connection = True
            return self._json(404, {"error": "not found"})
        ct = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        try: cl = int(self.headers.get("Content-Length") or "0")
        except ValueError: cl = 0
        ext: Extractor = self.server.extractor  # type: ignore[attr-defined]
        if not _REQ_SEM.acquire(timeout=5.0):
            self.close_connection = True
            return self._json(503, {"error": "sidecar busy"})
        streaming_upload = False
        try:
            if path in {"/analyze-video", "/analyze-animated"} and ct != "application/json":
                streaming_upload = True
                max_up = MAX_ANIMATED_BYTES if path == "/analyze-animated" else MAX_UPLOAD_BYTES
                if cl <= 0 or cl > max_up:
                    self.close_connection = True
                    return self._json(413 if cl > max_up else 400, {"error": "invalid payload size"})
                opts = self._parse_query_opts(parsed.query)
                if path == "/analyze-video":
                    res = ext.analyze_video_stream(self.rfile, cl, opts)
                else:
                    res = ext.analyze_animated_bytes(self.rfile.read(cl), opts)
                return self._json(200, res)
            try: req = json.loads(self.rfile.read(cl)) if 0 < cl <= (1 << 20) else None
            except Exception: req = None
            if not isinstance(req, dict):
                self.close_connection = True
                return self._json(400, {"error": "invalid json body"})
            if path == "/extract": self._json(200, ext.extract(req))
            elif path == "/media": data, mct, fname = ext.fetch_media(req); self._send(200, data, mct, {"X-Filename": fname})
            elif path == "/analyze-video": self._json(200, ext.analyze_video_req(req))
            else: return self._json(400, {"error": "binary body required for /analyze-animated"})
        except MediaTooLargeError:
            self.close_connection = True
            self._json(413, {"error": "media exceeds max_bytes"})
        except UnsupportedError as exc:
            if streaming_upload:
                self.close_connection = True
            self._json(422, {"error": str(exc), "unsupported": True})
        except Exception as exc:
            if streaming_upload:
                self.close_connection = True
            if not getattr(self.server, "quiet_logs", False):
                sys.stderr.write(f"[sidecar] 502 {path}: {type(exc).__name__}: {exc}\n")
            self._json(502, {"error": str(exc)})
        finally:
            _REQ_SEM.release()

def main() -> None:
    srv = SidecarHTTPServer((os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "6186"))))
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=srv.shutdown, daemon=True).start())
    try: srv.serve_forever()
    except KeyboardInterrupt: pass
    finally: srv.server_close()
if __name__ == "__main__": main()
