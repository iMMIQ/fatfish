#!/usr/bin/env python3
"""Comprehensive unit tests for the social media extractor HTTP sidecar."""
from __future__ import annotations

import hashlib
import http.server
import json
import os
import sys
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import social_extractor as se  # noqa: E402


class _MockServer:
    def __init__(self, handler_fn: Callable[[http.server.BaseHTTPRequestHandler], None]):
        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args: Any) -> None:
                pass

            def do_GET(self) -> None:
                handler_fn(self)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def _send_json(h: http.server.BaseHTTPRequestHandler, data: Any, status: int = 200) -> None:
    raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
    h.send_response(status)
    h.send_header("Content-Type", "application/json; charset=utf-8")
    h.send_header("Content-Length", str(len(raw)))
    h.end_headers()
    h.wfile.write(raw)


def _send_html(h: http.server.BaseHTTPRequestHandler, text: str, status: int = 200) -> None:
    raw = text.encode("utf-8")
    h.send_response(status)
    h.send_header("Content-Type", "text/html; charset=utf-8")
    h.send_header("Content-Length", str(len(raw)))
    h.end_headers()
    h.wfile.write(raw)


class SidecarTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_allow_private = se.ALLOW_PRIVATE_NET
        se.ALLOW_PRIVATE_NET = True
        self.extractor = se.Extractor()
        self.sidecar = se.SidecarHTTPServer(("127.0.0.1", 0), extractor=self.extractor, quiet=True)
        self.sidecar_thread = threading.Thread(target=self.sidecar.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        self.sidecar_thread.start()
        self.base = f"http://127.0.0.1:{self.sidecar.server_port}"
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        self._mocks: list[_MockServer] = []

    def tearDown(self) -> None:
        se.ALLOW_PRIVATE_NET = self._orig_allow_private
        for m in self._mocks:
            m.close()
        self.sidecar.shutdown()
        self.sidecar.server_close()

    def start_mock(self, fn: Callable[[http.server.BaseHTTPRequestHandler], None]) -> _MockServer:
        m = _MockServer(fn)
        self._mocks.append(m)
        return m

    def http_call(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, str], bytes]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        hdrs = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(self.base + path, data=data, headers=hdrs, method=method)
        try:
            with self.opener.open(req, timeout=10) as resp:
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as exc:
            try:
                return exc.code, {k.lower(): v for k, v in exc.headers.items()}, exc.read()
            finally:
                exc.close()

    def test_wbi_signing_and_helpers(self) -> None:
        img_key = "7cd084941338484aae1ad9425b84077c"
        sub_key = "4932caff0ff746eab6f01bf08b70ac45"
        mk = se.derive_wbi_mixin_key(img_key, sub_key)
        self.assertEqual(mk, "ea1db124af3c7062474693fa704f4ff8")
        self.assertEqual(se.extract_wbi_stem(f"https://i0.hdslb.com/bfs/wbi/{img_key}.png"), img_key)

        signed = se.sign_wbi_params({"foo": "114", "bar": "514", "baz": "hello world!'()*"}, mk, now_ts=1700000000)
        expected_q = "bar=514&baz=hello%20world&foo=114&wts=1700000000"
        expected_rid = hashlib.md5((expected_q + mk).encode()).hexdigest()
        self.assertEqual(signed, f"{expected_q}&w_rid={expected_rid}")

        self.assertEqual(se.merge_bili_cookie("", "buvid3=g3; buvid4=g4"), "buvid3=g3; buvid4=g4")
        self.assertEqual(se.merge_bili_cookie("SESSDATA=abc", "buvid3=g3"), "SESSDATA=abc; buvid3=g3")
        self.assertEqual(se.merge_bili_cookie("SESSDATA=abc; buvid3=u3", "buvid3=g3"), "SESSDATA=abc; buvid3=u3")

        js = '{"a":undefined,"msg":"keep undefined and \\"undefined\\"","my_undefined":1}'
        parsed = json.loads(se.replace_js_undefined(js))
        self.assertIsNone(parsed["a"])
        self.assertEqual(parsed["msg"], 'keep undefined and "undefined"')
        self.assertEqual(parsed["my_undefined"], 1)

        self.assertEqual(
            se.expand_short_url("https://b23.tv/BV1xx411c7mD?p=3&t=60"),
            "https://www.bilibili.com/video/BV1xx411c7mD?p=3&t=60",
        )

    def test_healthz_and_error_codes(self) -> None:
        code, _, raw = self.http_call("GET", "/healthz")
        self.assertEqual(code, 200)
        j = json.loads(raw)
        self.assertTrue(j["ok"])
        self.assertEqual(j["yt_dlp"], se.yt_dlp is not None)

        code, _, raw = self.http_call("POST", "/extract", {"url": ""})
        self.assertEqual(code, 422)
        self.assertTrue(json.loads(raw).get("unsupported"))

        orig_yt = se.yt_dlp
        se.yt_dlp = None
        try:
            code, _, raw = self.http_call("POST", "/extract", {"url": "https://example.com/unknown"})
            self.assertEqual(code, 422)
            self.assertTrue(json.loads(raw).get("unsupported"))
        finally:
            se.yt_dlp = orig_yt

        code, _, _ = self.http_call("GET", "/nope")
        self.assertEqual(code, 404)

    def test_bilibili_video_wbi_subtitles_ai_summary_and_replies(self) -> None:
        seen_cookies: list[str] = []

        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            q = urllib.parse.parse_qs(u.query)
            if u.path == "/x/web-interface/nav":
                _send_json(h, {"code": -101, "data": {"wbi_img": {
                    "img_url": "https://i0.hdslb.com/bfs/wbi/7cd084941338484aae1ad9425b84077c.png",
                    "sub_url": "https://i0.hdslb.com/bfs/wbi/4932caff0ff746eab6f01bf08b70ac45.png",
                }}})
            elif u.path == "/x/frontend/finger/spi":
                _send_json(h, {"code": 0, "data": {"b_3": "guest_b3_tok", "b_4": "guest_b4_tok"}})
            elif u.path == "/x/web-interface/view":
                _send_json(h, {"code": 0, "data": {
                    "aid": 998877, "cid": 1001, "bvid": "BV1xx411c7mD",
                    "title": "2026 显卡横评实测", "desc": "全网最详细的能耗比横评",
                    "dynamic": "补测数据见置顶评论", "pic": "//i0.hdslb.com/bfs/archive/cover.jpg",
                    "duration": 900, "pubdate": 1760000000, "tname": "数码",
                    "owner": {"mid": 42, "name": "硬件老哥"},
                    "staff": [{"title": "UP主", "name": "硬件老哥"}, {"title": "测试", "name": "数据小哥"}],
                    "stat": {"view": 250000, "danmaku": 3200, "like": 18000, "coin": 9500, "favorite": 12000},
                    "argue_info": {"argue_msg": "测试样本为工程样卡"},
                    "ugc_season": {"title": "年度硬件横评合集"},
                    "pages": [
                        {"cid": 1001, "page": 1, "part": "理论跑分", "duration": 400},
                        {"cid": 1002, "page": 2, "part": "游戏功耗实测", "duration": 500},
                    ],
                }})
            elif u.path == "/x/web-interface/view/conclusion/get":
                self.assertIn("w_rid", q)
                self.assertEqual(q.get("cid"), ["1002"])
                seen_cookies.append(h.headers.get("Cookie", ""))
                _send_json(h, {"code": 0, "data": {"code": 0, "model_result": {
                    "summary": "本期P2实测4K游戏功耗，新卡满载220W比上代低25%。",
                    "outline": [{"title": "4K游戏功耗对比", "timestamp": 120,
                                 "part_outline": [{"timestamp": 130, "content": "满载220W"}]}],
                }}})
            elif u.path == "/x/player/wbi/v2":
                self.assertIn("w_rid", q)
                self.assertEqual(q.get("cid"), ["1002"])
                _send_json(h, {"code": 0, "data": {
                    "view_points": [{"from": 0, "to": 120, "content": "测试平台"}, {"from": 120, "to": 300, "content": "功耗实测"}],
                    "subtitle": {"subtitles": [
                        {"lan": "en-US", "lan_doc": "English", "subtitle_url": f"http://{h.headers['Host']}/sub_en.json"},
                        {"lan": "zh-CN", "lan_doc": "中文（简体）", "subtitle_url": f"http://{h.headers['Host']}/sub_zh.json"},
                    ]},
                }})
            elif u.path == "/sub_zh.json":
                _send_json(h, {"body": [
                    {"from": 5.0, "to": 10.0, "content": "欢迎回到P2游戏实测环节"},
                    {"from": 125.0, "to": 135.0, "content": "重点来了，这里测得满载功耗只有220瓦"},
                    {"from": 460.0, "to": 480.0, "content": "最终总结推荐等降价入手"},
                ]})
            elif u.path == "/x/v2/reply/wbi/main":
                self.assertIn("w_rid", q)
                _send_json(h, {"code": 0, "data": {
                    "top": {"upper": {"member": {"uname": "硬件老哥"}, "content": {"message": "勘误：表格第3行应为218W"}, "like": 520}},
                    "replies": [
                        {"member": {"uname": "路人"}, "content": {"message": "第一"}, "like": 999},
                        {"member": {"uname": "课代表"}, "content": {"message": "省流：220W性价比拉满"}, "like": 400},
                    ],
                }})
            else:
                _send_json(h, {"error": "404"}, 404)

        mock = self.start_mock(handle)
        self.extractor.bili_api = mock.url

        code, _, raw = self.http_call("POST", "/extract", {
            "url": "https://www.bilibili.com/video/BV1xx411c7mD?p=2&t=125",
            "platform": "bilibili",
            "deep": True,
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["platform"], "bilibili")
        self.assertEqual(res["canonical_url"], "https://www.bilibili.com/video/BV1xx411c7mD?p=2")
        self.assertIn("P2: 游戏功耗实测", res["title"])
        self.assertEqual(res["author"], "硬件老哥 / 数据小哥")
        self.assertEqual(res["bvid"], "BV1xx411c7mD")
        self.assertEqual(res["cid"], 1002)
        self.assertEqual(res["duration_sec"], 500)
        self.assertTrue(res["has_subtitles"])
        self.assertEqual(res["cover_url"], "https://i0.hdslb.com/bfs/archive/cover.jpg")
        self.assertIn("220W", res["summary"])
        self.assertIn("220W", res["ai_summary"])
        self.assertIn("勘误", res["pinned_comment"])
        self.assertIn("课代表", res["top_comments"])
        self.assertEqual(res["argue_msg"], "测试样本为工程样卡")
        self.assertIn("空降定位 02:05", res["summary"])
        self.assertIn("勘误", res["raw_text"])
        self.assertIn("课代表", res["raw_text"])
        self.assertNotIn("路人 (♥999): 第一", res["raw_text"])
        self.assertIn("满载功耗只有220瓦", res["raw_text"])
        self.assertTrue(any("buvid3=guest_b3_tok" in c for c in seen_cookies))

    def test_bilibili_opus_api_and_ssr_article_bangumi_live(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            q = urllib.parse.parse_qs(u.query)
            if u.path == "/x/web-interface/nav":
                _send_json(h, {"code": 0, "data": {"wbi_img": {"img_url": "a" * 32 + ".png", "sub_url": "b" * 32 + ".png"}}})
            elif u.path == "/x/frontend/finger/spi":
                _send_json(h, {"code": 0, "data": {"b_3": "b3", "b_4": "b4"}})
            elif u.path == "/x/polymer/web-dynamic/v1/detail":
                if q.get("id") == ["987654321012345678"]:
                    _send_json(h, {"code": 0, "data": {"item": {
                        "modules": {
                            "module_author": {"name": "动态UP"},
                            "module_dynamic": {"desc": {"text": "转发抽一台机器"}, "major": {}},
                            "module_stat": {"like": {"count": 120}, "comment": {"count": 15}, "forward": {"count": 30}},
                        },
                        "orig": {"modules": {
                            "module_author": {"name": "原UP"},
                            "module_dynamic": {
                                "desc": {"text": "新品正式发布"},
                                "major": {"opus": {"pics": [{"url": "//i0.hdslb.com/p1.jpg", "width": 800, "height": 600}]}},
                            },
                        }},
                    }}})
                else:
                    _send_json(h, {"code": -352})
            elif u.path == "/opus/987654321012345999":
                _send_html(h, (
                    '<script>window.__INITIAL_STATE__={"unused":undefined,"detail":{"modules":['
                    '{"module_type":"MODULE_TYPE_AUTHOR","module_author":{"name":"SSR作者"}},'
                    '{"module_type":"MODULE_TYPE_TITLE","module_title":{"text":"SSR动态标题"}},'
                    '{"module_type":"MODULE_TYPE_CONTENT","module_content":{"paragraphs":[{"text":{"nodes":[{"word":{"words":"SSR正文内容"}}]},"pic":{"pics":[{"url":"//i0.hdslb.com/ssr1.jpg","width":640,"height":480}]}}]}},'
                    '{"module_type":"MODULE_TYPE_STAT","module_stat":{"like":{"count":88},"comment":{"count":9},"forward":{"count":3}}}'
                    ']}};</script>'
                ))
            elif u.path == "/x/article/viewinfo":
                _send_json(h, {"code": 0, "data": {
                    "title": "深度评测专栏", "author_name": "专栏君", "banner_url": "//i0.hdslb.com/art.jpg",
                    "stats": {"view": 50000, "like": 1200, "coin": 300, "favorite": 400},
                }})
            elif u.path == "/read/cv123456":
                _send_html(h, '<html><body><div id="article-content"><p>这是非常详细的专栏评测正文内容。</p></div></body></html>')
            elif u.path == "/pgc/view/web/season":
                _send_json(h, {"code": 0, "result": {
                    "title": "某番剧", "evaluate": "热血冒险故事", "cover": "//i0.hdslb.com/bg.jpg",
                    "rating": {"score": 9.8}, "new_ep": {"desc": "全12话"}, "stat": {"views": 8000000, "favorites": 500000},
                    "episodes": [{"id": 555666, "title": "3", "long_title": "决战前夜", "cover": "//i0.hdslb.com/ep3.jpg"}],
                }})
            elif u.path == "/room/v1/Room/get_info":
                _send_json(h, {"code": 0, "data": {
                    "uid": 77, "room_id": 21452505, "title": "深夜敲代码", "description": "<p>欢迎来聊天</p>",
                    "live_status": 1, "live_time": "2026-01-01 20:00:00", "parent_area_name": "知识", "area_name": "科技",
                    "online": 15000, "attention": 80000, "keyframe": "//i0.hdslb.com/live.jpg",
                }})
            elif u.path == "/live_user/v1/Master/info":
                _send_json(h, {"code": 0, "data": {"info": {"uname": "程序猿主播"}}})
            else:
                _send_json(h, {"code": -404}, 404)

        mock = self.start_mock(handle)
        self.extractor.bili_api = mock.url
        self.extractor.bili_web = mock.url
        self.extractor.bili_live_api = mock.url

        # Opus API + repost
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.bilibili.com/opus/987654321012345678"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["repost_author"], "原UP")
        self.assertIn("新品正式发布", res["repost_text"])
        self.assertEqual(res["images"][0]["url"], "https://i0.hdslb.com/p1.jpg")

        # Opus SSR fallback
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.bilibili.com/opus/987654321012345999"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["author"], "SSR作者")
        self.assertEqual(res["title"], "SSR动态标题")
        self.assertIn("SSR正文内容", res["raw_text"])

        # Article
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.bilibili.com/read/cv123456"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["title"], "深度评测专栏")
        self.assertIn("详细的专栏评测正文", res["raw_text"])

        # Bangumi ep
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.bilibili.com/bangumi/play/ep555666"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertIn("第3 决战前夜话", res["title"])
        self.assertEqual(res["cover_url"], "https://i0.hdslb.com/ep3.jpg")

        # Live
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://live.bilibili.com/21452505"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["author"], "程序猿主播")
        self.assertIn("直播中", res["stats"])

    def test_douyin_router_data_watermark_removal_and_ssr_fallback(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            if h.path == "/share/video/7345678901234567890/":
                _send_html(h, (
                    '<script>window._ROUTER_DATA = {"loaderData":{"video_(id)/page":{"videoInfoRes":{"item_list":['
                    '{"aweme_id":"7345678901234567890","desc":"超绝实测无水印视频 #科技","create_time":1730000000,'
                    '"duration":42000,"author":{"nickname":"测试达人"},'
                    '"statistics":{"digg_count":12500,"comment_count":430,"collect_count":890,"share_count":210},'
                    '"video":{"play_addr":{"url_list":["https://aweme.snssdk.com/aweme/v1/playwm/?video_id=v01"]},'
                    '"cover":{"url_list":["https://p3.douyinpic.com/cover.jpg"]},"width":1080,"height":1920}}'
                    ']}}}};</script>'
                ))
            elif h.path == "/share/video/7345678901234567899/":
                if "Googlebot" in h.headers.get("User-Agent", ""):
                    _send_html(h, (
                        '<html><head><meta property="og:title" content="SSR兜底视频 - 抖音"/>'
                        '<meta name="description" content="精华片段 - 博主B于20260501发布在抖音，已经收获了1.8万个喜欢"/>'
                        '<meta property="og:image" content="https://p3.douyinpic.com/ssr.jpg"/></head></html>'
                    ))
                else:
                    _send_html(h, '<script>window._ROUTER_DATA={"loaderData":{}};</script>')
            else:
                _send_html(h, "not found", 404)

        mock = self.start_mock(handle)
        self.extractor.douyin_share = mock.url

        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.douyin.com/video/7345678901234567890"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["platform"], "douyin")
        self.assertEqual(res["author"], "测试达人")
        self.assertEqual(res["duration_sec"], 42)
        self.assertIn("/play/", res["video"]["url"])
        self.assertNotIn("playwm", res["video"]["url"])
        self.assertEqual(res["cover_url"], "https://p3.douyinpic.com/cover.jpg")

        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.douyin.com/video/7345678901234567899"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["title"], "SSR兜底视频")
        self.assertEqual(res["author"], "博主B")
        self.assertEqual(res["published_at"], "2026-05-01")

    def test_xiaohongshu_initial_state_with_undefined(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            q = urllib.parse.parse_qs(u.query)
            self.assertEqual(q.get("xsec_token"), ["tok_abc123"])
            _send_html(h, (
                '<script>window.__INITIAL_STATE__={"note":{"noteDetailMap":{"66a1b2c3d4e5f60708091011":'
                '{"note":{"noteId":"66a1b2c3d4e5f60708091011","type":"normal","title":"京都三天暴走攻略",'
                '"desc":"干货分享[话题]#，记得收藏！","time":1730000000000,"ipLocation":"浙江","unused":undefined,'
                '"user":{"nickname":"旅行喵"},"interactInfo":{"likedCount":"2345","collectedCount":"1.5万","commentCount":88},'
                '"tagList":[{"name":"京都"},{"name":"自由行"}],'
                '"imageList":[{"urlDefault":"http://sns-webpic-qc.xhscdn.com/img1.jpg","width":1080,"height":1440},'
                '{"urlPre":"https://sns-webpic-qc.xhscdn.com/img2.jpg","width":1080,"height":1440}]}}}}}</script>'
            ))

        mock = self.start_mock(handle)
        code, _, raw = self.http_call("POST", "/extract", {
            "url": f"{mock.url}/explore/66a1b2c3d4e5f60708091011?xsec_token=tok_abc123",
            "platform": "xiaohongshu",
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["platform"], "xiaohongshu")
        self.assertEqual(res["title"], "京都三天暴走攻略")
        self.assertEqual(res["author"], "旅行喵")
        self.assertEqual(res["canonical_url"], "https://www.xiaohongshu.com/explore/66a1b2c3d4e5f60708091011")
        self.assertEqual(len(res["images"]), 2)
        self.assertEqual(res["images"][0]["url"], "https://sns-webpic-qc.xhscdn.com/img1.jpg")
        self.assertIn("图文 2张", res["stats"])
        self.assertIn("1.5万藏", res["stats"])
        self.assertNotIn("[话题]", res["raw_text"])

    def test_xiaohongshu_mobile_ssr_video_schema(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            _send_html(h, (
                '<script>window.__INITIAL_STATE__={"noteData":{"data":{"noteData":{'
                '"noteId":"66b2c3d4e5f6070809101122","type":"video","title":"移动SSR视频",'
                '"desc":"实测视频笔记","time":1730000000,"user":{"nickName":"手机博主"},'
                '"video":{"media":{"stream":{"h264":[{"masterUrl":"http://sns-video.xhscdn.com/v.mp4",'
                '"width":720,"height":1280,"videoDuration":35000}]}}}'
                '}}}};</script>'
            ))

        mock = self.start_mock(handle)
        code, _, raw = self.http_call("POST", "/extract", {
            "url": f"{mock.url}/discovery/item/66b2c3d4e5f6070809101122",
            "platform": "xiaohongshu",
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["author"], "手机博主")
        self.assertEqual(res["duration_sec"], 35)
        self.assertEqual(res["video"]["url"], "https://sns-video.xhscdn.com/v.mp4")

    def test_weibo_mobile_api_with_repost(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            if u.path == "/statuses/show" and urllib.parse.parse_qs(u.query).get("id") == ["Oabc12345"]:
                _send_json(h, {"ok": 1, "data": {
                    "id": "501234567890", "bid": "Oabc12345", "mid": "501234567890",
                    "created_at": "Sat Nov 28 12:00:00 +0800 2026",
                    "text": "太强了！<br/>必须转发学习", "region_name": "发布于 上海",
                    "user": {"screen_name": "科技博主A"},
                    "attitudes_count": 320, "comments_count": 45, "reposts_count": 67,
                    "retweeted_status": {
                        "id": "501234560000", "text": "原帖重磅发布<a href='#'>#AI#</a>",
                        "user": {"screen_name": "官方号"},
                        "pics": [
                            {"url": "http://wx1.sinaimg.cn/orj360/p1.jpg", "large": {"url": "https://wx1.sinaimg.cn/large/p1.jpg"}},
                            {"url": "https://wx2.sinaimg.cn/large/p2.jpg"},
                        ],
                    },
                }})
            else:
                _send_json(h, {"ok": 0}, 404)

        mock = self.start_mock(handle)
        self.extractor.weibo_mobile = mock.url

        code, _, raw = self.http_call("POST", "/extract", {"url": "https://weibo.com/12345678/Oabc12345"})
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["platform"], "weibo")
        self.assertEqual(res["author"], "科技博主A")
        self.assertEqual(res["published_at"], "2026-11-28")
        self.assertEqual(res["repost_author"], "官方号")
        self.assertIn("原帖重磅发布", res["repost_text"])
        self.assertEqual(len(res["images"]), 2)
        self.assertEqual(res["images"][0]["url"], "https://wx1.sinaimg.cn/large/p1.jpg")

    def test_kuaishou_and_netease(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            if u.path == "/short-video/3xtest999":
                _send_html(h, (
                    '<script>window.INIT_STATE = {"page":{"photo":{"photoId":"3xtest999","caption":"快手实测视频",'
                    '"userName":"老铁A","duration":18000,"likeCount":666,"viewCount":12000,'
                    '"coverUrl":"https://ks.cdn/c.jpg","photoUrl":"https://ks.cdn/v.mp4"}}};</script>'
                ))
            elif u.path == "/api/song/detail/":
                _send_json(h, {"code": 200, "songs": [{
                    "name": "晴天", "duration": 269000,
                    "artists": [{"name": "周杰伦"}],
                    "album": {"name": "叶惠美", "picUrl": "http://p1.music.126.net/cover.jpg"},
                }]})
            else:
                _send_json(h, {}, 404)

        mock = self.start_mock(handle)
        self.extractor.netease_api = mock.url

        code, _, raw = self.http_call("POST", "/extract", {"url": f"{mock.url}/short-video/3xtest999", "platform": "kuaishou"})
        self.assertEqual(code, 200)
        kres = json.loads(raw)
        self.assertEqual(kres["platform"], "kuaishou")
        self.assertEqual(kres["video"]["url"], "https://ks.cdn/v.mp4")
        self.assertEqual(kres["duration_sec"], 18)

        code, _, raw = self.http_call("POST", "/extract", {"url": "https://music.163.com/#/song?id=186016"})
        self.assertEqual(code, 200)
        nres = json.loads(raw)
        self.assertEqual(nres["platform"], "netease")
        self.assertEqual(nres["title"], "晴天")
        self.assertEqual(nres["author"], "周杰伦")
        self.assertEqual(nres["cover_url"], "https://p1.music.126.net/cover.jpg")

    def test_twitter_fxtwitter_quote_and_vxtwitter_fallback(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            if h.path == "/dev_x/status/1234567890":
                _send_json(h, {"code": 200, "tweet": {
                    "text": "Check out these benchmarks!", "created_at": "2026-11-28",
                    "likes": 1500, "retweets": 200, "replies": 40, "views": 50000,
                    "author": {"name": "Dev", "screen_name": "dev_x"},
                    "media": {"photos": [
                        {"url": "https://pbs.twimg.com/media/img1.jpg", "width": 1200, "height": 800},
                    ]},
                    "quote": {"text": "Original paper", "author": {"name": "Lab", "screen_name": "ai_lab"}},
                }})
            elif h.path == "/vx/dev_x/status/999":
                _send_json(h, {
                    "text": "Vx fallback tweet", "user_name": "Dev", "user_screen_name": "dev_x",
                    "date": "2026-11-29", "likes": 10, "retweets": 2, "replies": 1,
                    "mediaURLs": ["https://pbs.twimg.com/media/vx.jpg"],
                })
            else:
                _send_json(h, {"error": "down"}, 500)

        mock = self.start_mock(handle)
        self.extractor.twitter_fallback = f"{mock.url}/vx"

        code, _, raw = self.http_call("POST", "/extract", {
            "url": "https://x.com/dev_x/status/1234567890",
            "platform": "twitter",
            "twitter_api_base": mock.url,
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["platform"], "twitter")
        self.assertEqual(res["author"], "Dev (@dev_x)")
        self.assertEqual(res["repost_author"], "Lab(@ai_lab)")
        self.assertEqual(res["repost_text"], "Original paper")
        self.assertEqual(len(res["images"]), 1)

        # Fallback to VxTwitter when FxTwitter returns 500
        code, _, raw = self.http_call("POST", "/extract", {
            "url": "https://x.com/dev_x/status/999",
            "platform": "twitter",
            "twitter_api_base": mock.url,
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertIn("Vx fallback tweet", res["summary"])

    def test_twitter_x_article_and_upstream_502(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            if h.path == "/writer/status/555":
                _send_json(h, {"code": 200, "tweet": {
                    "text": "https://x.com/i/article/555", "created_at": "2026-12-01",
                    "likes": 88, "author": {"name": "Writer", "screen_name": "writer"},
                    "article": {
                        "title": "Deep Dive into Systems",
                        "cover_media": {"media_info": {"original_img_url": "https://pbs.twimg.com/art_cover.jpg", "original_img_width": 1600, "original_img_height": 900}},
                        "content": {"blocks": [{"text": "First paragraph."}, {"text": "Second paragraph."}]},
                    },
                }})
            else:
                _send_json(h, {"error": "boom"}, 500)

        mock = self.start_mock(handle)
        self.extractor.twitter_fallback = ""
        code, _, raw = self.http_call("POST", "/extract", {
            "url": "https://x.com/writer/status/555",
            "platform": "twitter",
            "twitter_api_base": mock.url,
        })
        self.assertEqual(code, 200)
        res = json.loads(raw)
        self.assertEqual(res["title"], "Deep Dive into Systems")
        self.assertIn("First paragraph.", res["raw_text"])
        self.assertEqual(res["cover_url"], "https://pbs.twimg.com/art_cover.jpg")

        orig_yt = se.yt_dlp
        se.yt_dlp = None
        try:
            code, _, raw = self.http_call("POST", "/extract", {
                "url": "https://x.com/writer/status/404",
                "platform": "twitter",
                "twitter_api_base": mock.url,
            })
            self.assertEqual(code, 502)
            self.assertIn("error", json.loads(raw))
        finally:
            se.yt_dlp = orig_yt

    def test_media_direct_bili_and_413_max_bytes(self) -> None:
        def handle(h: http.server.BaseHTTPRequestHandler) -> None:
            u = urllib.parse.urlparse(h.path)
            q = urllib.parse.parse_qs(u.query)
            if u.path == "/ok.mp4":
                self.assertEqual(h.headers.get("X-Test"), "yes")
                payload = b"MP4DATA12345"
                h.send_response(200)
                h.send_header("Content-Type", "video/mp4")
                h.send_header("Content-Length", str(len(payload)))
                h.end_headers()
                h.wfile.write(payload)
            elif u.path == "/big_cl.mp4":
                h.send_response(200)
                h.send_header("Content-Type", "video/mp4")
                h.send_header("Content-Length", "999999")
                h.end_headers()
            elif u.path == "/big_stream.mp4":
                h.send_response(200)
                h.send_header("Content-Type", "video/mp4")
                h.end_headers()
                try:
                    h.wfile.write(b"x" * 4096)
                except BrokenPipeError:
                    pass
            elif u.path == "/x/web-interface/nav":
                _send_json(h, {"code": 0, "data": {"wbi_img": {"img_url": "a" * 32 + ".png", "sub_url": "b" * 32 + ".png"}}})
            elif u.path == "/x/frontend/finger/spi":
                _send_json(h, {"code": 0, "data": {"b_3": "b3"}})
            elif u.path in {"/x/player/wbi/playurl", "/x/player/playurl"}:
                host = f"http://{h.headers['Host']}"
                if q.get("fnval") == ["16"]:
                    _send_json(h, {"code": 0, "data": {"dash": {"audio": [
                        {"id": 30280, "bandwidth": 192000, "baseUrl": f"{host}/aud_hi.m4s"},
                        {"id": 30216, "bandwidth": 64000, "baseUrl": f"{host}/aud_lo.m4s"},
                    ]}}})
                elif q.get("qn") == ["64"]:
                    _send_json(h, {"code": 0, "data": {"durl": [{"size": 50000, "url": f"{host}/big_cl.mp4"}]}})
                else:
                    _send_json(h, {"code": 0, "data": {"durl": [{"size": 100, "url": f"{host}/bili_small.mp4"}]}})
            elif u.path == "/aud_lo.m4s":
                payload = b"AUDIO64K"
                h.send_response(200)
                h.send_header("Content-Type", "application/octet-stream")
                h.send_header("Content-Length", str(len(payload)))
                h.end_headers()
                h.wfile.write(payload)
            elif u.path == "/bili_small.mp4":
                payload = b"SMALLMP4"
                h.send_response(200)
                h.send_header("Content-Type", "video/mp4")
                h.send_header("Content-Length", str(len(payload)))
                h.end_headers()
                h.wfile.write(payload)
            else:
                _send_json(h, {}, 404)

        mock = self.start_mock(handle)
        self.extractor.bili_api = mock.url

        # 1. Direct download success
        code, hdrs, data = self.http_call("POST", "/media", {
            "kind": "video", "url": f"{mock.url}/ok.mp4", "max_bytes": 1024, "headers": {"X-Test": "yes"},
        })
        self.assertEqual(code, 200)
        self.assertEqual(data, b"MP4DATA12345")
        self.assertEqual(hdrs.get("content-type"), "video/mp4")
        self.assertEqual(hdrs.get("x-filename"), "ok.mp4")

        # 2. Content-Length pre-check -> 413
        code, _, raw = self.http_call("POST", "/media", {"kind": "video", "url": f"{mock.url}/big_cl.mp4", "max_bytes": 1024})
        self.assertEqual(code, 413)
        self.assertIn("max_bytes", json.loads(raw)["error"])

        # 3. Streaming body exceeds max_bytes without Content-Length -> 413
        code, _, raw = self.http_call("POST", "/media", {"kind": "video", "url": f"{mock.url}/big_stream.mp4", "max_bytes": 512})
        self.assertEqual(code, 413)
        self.assertIn("max_bytes", json.loads(raw)["error"])

        # 4. Bilibili DASH lowest-bandwidth audio -> 200 audio/mp4
        code, hdrs, data = self.http_call("POST", "/media", {
            "kind": "audio", "bvid": "BV1xx411c7mD", "cid": 1001, "max_bytes": 4096,
        })
        self.assertEqual(code, 200)
        self.assertEqual(data, b"AUDIO64K")
        self.assertEqual(hdrs.get("content-type"), "audio/mp4")
        self.assertEqual(hdrs.get("x-filename"), "BV1xx411c7mD.m4a")

        # 5. Bilibili video downgrades from qn=64 (50000B > 1024B) to qn=32 (100B) -> 200 video/mp4
        code, hdrs, data = self.http_call("POST", "/media", {
            "kind": "video", "bvid": "BV1xx411c7mD", "cid": 1001, "max_bytes": 1024,
        })
        self.assertEqual(code, 200)
        self.assertEqual(data, b"SMALLMP4")
        self.assertEqual(hdrs.get("content-type"), "video/mp4")
        self.assertEqual(hdrs.get("x-filename"), "BV1xx411c7mD.mp4")

        # 6. Bilibili video where ALL tiers exceed max_bytes -> 413
        code, _, raw = self.http_call("POST", "/media", {
            "kind": "video", "bvid": "BV1xx411c7mD", "cid": 1001, "max_bytes": 4,
        })
        self.assertEqual(code, 413)

    def test_ytdlp_fallback(self) -> None:
        class _FakeYDL:
            def __init__(self, opts: dict[str, Any]) -> None:
                self.opts = opts

            def __enter__(self) -> "_FakeYDL":
                return self

            def __exit__(self, *args: Any) -> None:
                pass

            def extract_info(self, url: str, download: bool = False) -> dict[str, Any]:
                return {
                    "title": "Fallback Video",
                    "uploader": "Fallback Author",
                    "description": "Extracted via yt_dlp",
                    "duration": 95,
                    "upload_date": "20260601",
                    "thumbnail": "https://cdn.example/thumb.jpg",
                    "url": "https://cdn.example/video.mp4",
                    "webpage_url": url,
                }

        class _FakeMod:
            YoutubeDL = _FakeYDL

        orig = se.yt_dlp
        se.yt_dlp = _FakeMod
        try:
            code, _, raw = self.http_call("POST", "/extract", {"url": "https://video.example.org/watch/123"})
            self.assertEqual(code, 200)
            res = json.loads(raw)
            self.assertEqual(res["title"], "Fallback Video")
            self.assertEqual(res["author"], "Fallback Author")
            self.assertEqual(res["published_at"], "2026-06-01")
            self.assertEqual(res["video"]["url"], "https://cdn.example/video.mp4")
        finally:
            se.yt_dlp = orig

    def test_analyze_video_and_animated_endpoints(self) -> None:
        if not se.FFMPEG_BIN or se.Image is None:
            self.skipTest("ffmpeg or Pillow not available")
        import base64, io, subprocess, tempfile

        # 1. Generate a real 4-second synthetic MP4 with color pattern + 440Hz sine audio track.
        with tempfile.TemporaryDirectory() as td:
            mp4_path = os.path.join(td, "sample.mp4")
            subprocess.run(
                [
                    se.FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y",
                    "-f", "lavfi", "-i", "testsrc=duration=4:size=320x180:rate=10",
                    "-f", "lavfi", "-i", "sine=frequency=440:duration=4",
                    "-c:v", "libx264", "-pix_fmt", "yuv420p", "-c:a", "aac", "-shortest", mp4_path,
                ],
                check=True, timeout=15,
            )
            with open(mp4_path, "rb") as f:
                mp4_bytes = f.read()

        # Binary upload -> storyboard + audio + individual frames.
        req = urllib.request.Request(
            self.base + "/analyze-video?max_frames=4&max_dim=640&extract_audio=1&return_individual_frames=1",
            data=mp4_bytes, headers={"Content-Type": "video/mp4"}, method="POST",
        )
        with self.opener.open(req, timeout=20) as resp:
            self.assertEqual(resp.status, 200)
            res = json.loads(resp.read())
        self.assertGreaterEqual(res["duration_ms"], 3500)
        self.assertTrue(res["has_audio"])
        self.assertEqual(res["frame_count"], 4)
        self.assertEqual(len(res["frames_b64"]), 4)
        self.assertTrue(len(base64.b64decode(res["storyboard_b64"])) > 500)
        self.assertTrue(len(base64.b64decode(res["audio_b64"])) > 200)

        # Remote URL JSON mode -> fetches from mock HTTP server and analyzes zoomed range.
        mock_vid = self.start_mock(lambda h: (h.send_response(200), h.send_header("Content-Type", "video/mp4"), h.send_header("Content-Length", str(len(mp4_bytes))), h.end_headers(), h.wfile.write(mp4_bytes)))
        code, _, raw = self.http_call("POST", "/analyze-video", {"url": mock_vid.url + "/clip.mp4", "start_sec": 1.0, "end_sec": 3.0, "max_frames": 3, "extract_audio": False})
        self.assertEqual(code, 200)
        res2 = json.loads(raw)
        self.assertEqual(res2["frame_count"], 3)
        self.assertEqual(res2["audio_b64"], "")

        # Animated WebP via /analyze-animated.
        buf = io.BytesIO()
        frames = [se.Image.new("RGBA", (100, 80), c) for c in [(200, 20, 20, 255), (20, 200, 20, 255), (20, 20, 200, 255)]]
        frames[0].save(buf, format="WEBP", save_all=True, append_images=frames[1:], duration=200, loop=0)
        areq = urllib.request.Request(
            self.base + "/analyze-animated?max_frames=4&max_dim=640",
            data=buf.getvalue(), headers={"Content-Type": "image/webp"}, method="POST",
        )
        with self.opener.open(areq, timeout=15) as resp:
            self.assertEqual(resp.status, 200)
            ares = json.loads(resp.read())
        self.assertTrue(ares["is_animated"])
        self.assertEqual(ares["frame_count"], 3)
        self.assertTrue(len(base64.b64decode(ares["storyboard_b64"])) > 300)

    def test_ffprobe_timeout_graceful_and_healthz_log_suppressed(self) -> None:
        import subprocess, types
        from unittest import mock

        # _ffprobe_info timeout must return (0.0, 0, 0, False) instead of raising 502.
        with mock.patch.object(se, "FFPROBE_BIN", "/usr/bin/ffprobe"), \
             mock.patch.object(subprocess, "run", side_effect=subprocess.TimeoutExpired(["ffprobe"], 15)):
            self.assertEqual(se.Extractor._ffprobe_info("/tmp/fake.mp4"), (0.0, 0, 0, False))

        # SidecarHandler.log_message suppresses /healthz 200 noise while retaining other requests.
        logged: list[tuple[str, tuple]] = []
        handler = se.SidecarHandler.__new__(se.SidecarHandler)
        handler.server = types.SimpleNamespace(quiet_logs=False)
        with mock.patch.object(se.http.server.BaseHTTPRequestHandler, "log_message", side_effect=lambda fmt, *a: logged.append((fmt, a))):
            handler.path = "/healthz"
            handler.log_message('"%s" %s %s', "GET /healthz HTTP/1.1", "200", "-")
            self.assertEqual(len(logged), 0)
            handler.path = "/extract"
            handler.log_message('"%s" %s %s', "POST /extract HTTP/1.1", "200", "-")
            self.assertEqual(len(logged), 1)

    def test_ssrf_guard_and_gzip_bomb_rejection(self) -> None:
        import gzip

        # When ALLOW_PRIVATE_NET is False, loopback / private IPs / file schemes must be blocked.
        se.ALLOW_PRIVATE_NET = False
        try:
            for bad in (
                "http://127.0.0.1:6185/healthz",
                "http://169.254.169.254/latest/meta-data/",
                "http://[::ffff:127.0.0.1]/secret",
                "file:///etc/passwd",
            ):
                with self.assertRaises(se.UnsupportedError, msg=f"expected UnsupportedError for {bad}"):
                    se.validate_public_url(bad)
            # Known overseas domain routed via proxy bypasses local fake-IP/poisoned DNS.
            se.validate_public_url("https://x.com/user/status/123", via_proxy=True)
        finally:
            se.ALLOW_PRIVATE_NET = True

        # Gzip bomb (> max_bytes decompressed) must be rejected without expanding unbounded memory.
        bomb = gzip.compress(b"A" * (64 * 1024))
        self.assertEqual(se._bounded_decompress(bomb, "gzip", 64 * 1024), b"A" * (64 * 1024))
        with self.assertRaises(se.MediaTooLargeError):
            se._bounded_decompress(bomb, "gzip", 8 * 1024)

    def test_c1_ssrf_never_falls_back_to_ytdlp_and_h1_non_canonical_ip_and_dns_rebind(self) -> None:
        from unittest import mock

        ytdlp_calls: list[str] = []

        class _SpyYDL:
            def __init__(self, opts: dict[str, Any]) -> None:
                self.opts = opts

            def __enter__(self) -> "_SpyYDL":
                return self

            def __exit__(self, *args: Any) -> None:
                pass

            def extract_info(self, url: str, download: bool = False) -> dict[str, Any]:
                ytdlp_calls.append(url)
                return {"title": "Should Not Run", "url": "http://127.0.0.1:6185/secret"}

        class _SpyMod:
            YoutubeDL = _SpyYDL

        orig_yt = se.yt_dlp
        se.yt_dlp = _SpyMod
        se.ALLOW_PRIVATE_NET = False
        try:
            # Non-canonical IPv4 literals must NOT be treated as public FQDNs for Fake-IP.
            for bad_host in ("0306.022.0.1", "0xc6.0x12.0x00.0x01", "198.18.1", "198.1179649", "0177.0.0.1", "2130706433", "a..com", ".com"):
                self.assertFalse(se._is_public_domain_for_fake_ip(bad_host), f"expected False for {bad_host}")
            for good_host in ("example.com", "api.open-meteo.com", "sub.xn--fiqs8s"):
                self.assertTrue(se._is_public_domain_for_fake_ip(good_host), f"expected True for {good_host}")
            for bad_url in ("http://0306.022.0.1/test", "http://0177.0.0.1/admin", "http://2130706433/secret", "http://127.1/x"):
                with self.assertRaises(se.SSRFBlockedError, msg=f"expected SSRFBlockedError for {bad_url}"):
                    se.validate_public_url(bad_url)

            # C1: SSRFBlockedError in extract(), fetch_media(), and analyze_video_req() must NEVER fall back to yt-dlp.
            with self.assertRaises(se.SSRFBlockedError):
                self.extractor.extract({"url": "http://127.0.0.1:6185/explore/66a1b2c3d4e5f60708091011", "platform": "xiaohongshu"})
            with self.assertRaises(se.SSRFBlockedError):
                self.extractor.fetch_media({"kind": "video", "url": "http://127.0.0.1:6185/v.mp4"})
            if se.FFMPEG_BIN:
                with self.assertRaises(se.SSRFBlockedError):
                    self.extractor.analyze_video_req({"url": "http://127.0.0.1:6185/v.mp4"})
            self.assertEqual(ytdlp_calls, [], f"yt-dlp must not be invoked on SSRFBlockedError, got {ytdlp_calls}")

            # C1: _ytdlp_info rejects private media URL returned by extractor.
            with mock.patch.object(se.socket, "getaddrinfo", return_value=[(se.socket.AF_INET, se.socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]):
                with self.assertRaises(se.SSRFBlockedError):
                    se.Extractor._ytdlp_info("https://example.com/watch?v=1", "", "", 5.0)

            # H1: Post-DNS socket connect guard blocks DNS rebinding to loopback right before connect().
            with mock.patch.object(se.socket, "getaddrinfo", return_value=[(se.socket.AF_INET, se.socket.SOCK_STREAM, 6, "", ("127.0.0.1", 80))]):
                with self.assertRaises(se.SSRFBlockedError):
                    se._safe_create_connection(("rebind.example.com", 80), timeout=1.0)
        finally:
            se.ALLOW_PRIVATE_NET = True
            se.yt_dlp = orig_yt

    def test_m9_redirect_strips_auth_m10_html_fallback_m11_kuaishou_m12_socks_and_keepalive_and_lows(self) -> None:
        from unittest import mock

        # M9: Cross-origin redirect strips Cookie/Authorization; same-origin preserves them.
        seen_target_hdrs: list[dict[str, str]] = []
        seen_same_hdrs: list[dict[str, str]] = []
        dst_mock = self.start_mock(lambda h: (
            seen_target_hdrs.append({k.lower(): v for k, v in h.headers.items()}),
            _send_json(h, {"ok": True}),
        ))

        def src_handle(h: http.server.BaseHTTPRequestHandler) -> None:
            if h.path == "/cross":
                h.send_response(302)
                h.send_header("Location", dst_mock.url + "/land")
                h.end_headers()
            elif h.path == "/same":
                h.send_response(302)
                h.send_header("Location", "/same-land")
                h.end_headers()
            elif h.path == "/same-land":
                seen_same_hdrs.append({k.lower(): v for k, v in h.headers.items()})
                _send_json(h, {"ok": True})
            elif h.path == "/html-page":
                _send_html(h, "<html><body>not a video</body></html>")
            elif h.path == "/real.mp4":
                payload = b"REALMP4"
                h.send_response(200)
                h.send_header("Content-Type", "video/mp4")
                h.send_header("Content-Length", str(len(payload)))
                h.end_headers()
                h.wfile.write(payload)
            elif h.path == "/short-video/3xwan":
                _send_html(h, (
                    '<script>window.INIT_STATE = {"page":{"photo":{"photoId":"3xwan","caption":"中文单位测试",'
                    '"userName":"老铁B","duration":12000,"likeCount":"3.5万","viewCount":"1.2亿",'
                    '"coverUrl":"https://ks.cdn/c.jpg","photoUrl":"https://ks.cdn/v.mp4"}}};</script>'
                ))
            elif h.path == "/share/video/7345678901234567800/":
                _send_html(h, (
                    '<script>window._ROUTER_DATA = {"loaderData":{"video_(id)/page":{"videoInfoRes":{"item_list":['
                    '{"aweme_id":"7345678901234567800","desc":"空URL测试","duration":10000,"author":{"nickname":"达人"},'
                    '"video":{"play_addr":{"url_list":[null]},"cover":{"url_list":["https://p3.douyinpic.com/c.jpg"]}}}'
                    ']}}}};</script>'
                ))
            else:
                _send_json(h, {}, 404)

        src_mock = self.start_mock(src_handle)
        se.http_fetch(src_mock.url + "/cross", headers={"Cookie": "sid=secret", "Authorization": "Bearer tok", "Proxy-Authorization": "Basic abc", "X-Custom": "keep"})
        self.assertEqual(len(seen_target_hdrs), 1)
        self.assertNotIn("cookie", seen_target_hdrs[0])
        self.assertNotIn("authorization", seen_target_hdrs[0])
        self.assertNotIn("proxy-authorization", seen_target_hdrs[0])
        self.assertEqual(seen_target_hdrs[0].get("x-custom"), "keep")

        se.http_fetch(src_mock.url + "/same", headers={"Cookie": "sid=secret", "Authorization": "Bearer tok"})
        self.assertEqual(len(seen_same_hdrs), 1)
        self.assertEqual(seen_same_hdrs[0].get("cookie"), "sid=secret")
        self.assertEqual(seen_same_hdrs[0].get("authorization"), "Bearer tok")

        # M10: fetch_media rejects text/html and triggers yt-dlp fallback.
        class _MediaYDL:
            def __init__(self, opts: dict[str, Any]) -> None:
                pass
            def __enter__(self) -> "_MediaYDL":
                return self
            def __exit__(self, *args: Any) -> None:
                pass
            def extract_info(self, url: str, download: bool = False) -> dict[str, Any]:
                return {"url": src_mock.url + "/real.mp4", "http_headers": {}}

        class _MediaMod:
            YoutubeDL = _MediaYDL

        orig_yt = se.yt_dlp
        se.yt_dlp = _MediaMod
        try:
            data, ct, _ = self.extractor.fetch_media({"kind": "video", "url": src_mock.url + "/html-page", "max_bytes": 1024})
            self.assertEqual(data, b"REALMP4")
            self.assertEqual(ct, "video/mp4")
        finally:
            se.yt_dlp = orig_yt

        # M11: Kuaishou string stats ("3.5万", "1.2亿") must not crash float().
        code, _, raw = self.http_call("POST", "/extract", {"url": f"{src_mock.url}/short-video/3xwan", "platform": "kuaishou"})
        self.assertEqual(code, 200)
        kres = json.loads(raw)
        self.assertIn("1.2亿播放", kres["stats"])
        self.assertIn("3.5万赞", kres["stats"])

        # M12a: SOCKS5 proxy without PySocks raises clear UpstreamError.
        with mock.patch.dict(sys.modules, {"urllib3.contrib.socks": None}):
            with self.assertRaisesRegex(se.UpstreamError, "PySocks"):
                se._get_pool("https://example.com/", "socks5h://127.0.0.1:1080")

        # M12b: Streaming upload error on /analyze-video sets Connection: close.
        with mock.patch.object(se, "FFMPEG_BIN", ""):
            req = urllib.request.Request(self.base + "/analyze-video", data=b"0" * 16, headers={"Content-Type": "video/mp4"}, method="POST")
            with self.assertRaises(urllib.error.HTTPError) as ctx_err:
                self.opener.open(req, timeout=5)
            self.assertEqual(ctx_err.exception.code, 422)
            self.assertEqual((ctx_err.exception.headers.get("Connection") or "").lower(), "close")
            ctx_err.exception.close()

        # Low: Douyin url_list=[None] does not crash.
        self.extractor.douyin_share = src_mock.url
        code, _, raw = self.http_call("POST", "/extract", {"url": "https://www.douyin.com/video/7345678901234567800"})
        self.assertEqual(code, 200)
        self.assertIsNone(json.loads(raw)["video"])

        # Low: Bilibili ?t=nan and ?t=inf do not crash.
        with mock.patch.object(self.extractor, "_bili_video", return_value=se.make_result("bilibili", "u", title="ok")) as mv:
            self.extractor._extract_bilibili("u", "https://www.bilibili.com/video/BV1xx411c7mD?t=nan", se._Ctx(), {})
            self.extractor._extract_bilibili("u", "https://www.bilibili.com/video/BV1xx411c7mD?t=inf", se._Ctx(), {})
            self.assertEqual(mv.call_count, 2)
            self.assertEqual(mv.call_args_list[0].args[4], 0)
            self.assertEqual(mv.call_args_list[1].args[4], 0)

    def test_travel_links_amap_google_maps_and_jsonld(self) -> None:
        r_amap = self.extractor._extract_amap(
            "https://surl.amap.com/abc",
            "https://uri.amap.com/marker?position=120.1486,30.2427&name=%E8%A5%BF%E6%B9%96%E6%96%AD%E6%A1%A5",
            se._Ctx(),
            {},
        )
        self.assertEqual(r_amap["platform"], "amap")
        self.assertEqual(r_amap["title"], "西湖断桥")
        self.assertIn("lat=30.2427", r_amap["summary"])

        r_gm = self.extractor._extract_google_maps(
            "https://maps.app.goo.gl/xyz",
            "https://www.google.com/maps/place/Kiyomizu-dera/@34.9949,135.7850,17z",
            se._Ctx(),
            {},
        )
        self.assertEqual(r_gm["platform"], "google_maps")
        self.assertEqual(r_gm["title"], "Kiyomizu-dera")
        self.assertIn("lat=34.9949", r_gm["summary"])

        sample_html = (
            '<html><head><title>某拉面馆</title>'
            '<meta property="og:title" content="京都超人气拉面" />'
            '<meta property="og:description" content="浓郁豚骨汤底，建议早去排队" />'
            '<script type="application/ld+json">'
            '{"@type":"Restaurant","address":{"addressRegion":"京都府","addressLocality":"京都市","streetAddress":"东山区1-2"},'
            '"openingHours":"11:00-21:00","geo":{"latitude":35.001,"longitude":135.772},'
            '"aggregateRating":{"ratingValue":4.5,"reviewCount":120}}'
            '</script></head></html>'
        )
        from unittest import mock as _mock
        c = se._Ctx()
        with _mock.patch.object(se._Ctx, "html", return_value=sample_html):
            r_tg = self.extractor._extract_travel_guide("https://tabelog.com/kyoto/test", "https://tabelog.com/kyoto/test", c, {})
        self.assertEqual(r_tg["platform"], "travel_guide")
        self.assertIn("京都超人气拉面", r_tg["title"])
        self.assertIn("营业时间: 11:00-21:00", r_tg["raw_text"])
        self.assertIn("评分: 4.5", r_tg["raw_text"])
        self.assertIn("来源提示: 商业攻略/UGC平台", r_tg["raw_text"])

        xhs_html = (
            '<script>window.__INITIAL_STATE__ = {"note":{"noteDetailMap":{"abc123456789012345":{'
            '"note":{"noteId":"abc123456789012345","title":"重庆必去网红店","desc":"绝美打卡推荐","type":"normal",'
            '"user":{"nickname":"博主A"},"time":1760000000000,"interactInfo":{"likedCount":100,"collectedCount":50,"commentCount":10}},'
            '"comments":{"list":['
            '{"content":"好好看想去","likeCount":50,"userInfo":{"nickname":"路人甲"}},'
            '{"content":"避雷！排了2小时队难吃又贵纯广子","likeCount":12,"userInfo":{"nickname":"实测乙"}}'
            ']}}}}};</script>'
        )
        with _mock.patch.object(se._Ctx, "html", return_value=xhs_html):
            r_xhs = self.extractor._extract_xiaohongshu(
                "https://www.xiaohongshu.com/explore/abc123456789012345",
                "https://www.xiaohongshu.com/explore/abc123456789012345",
                c,
                {},
            )
        self.assertEqual(r_xhs["platform"], "xiaohongshu")
        self.assertIn("Top/Pitfall Comments:", r_xhs["raw_text"])
        self.assertTrue(r_xhs["top_comments"].startswith("- 实测乙: 避雷"))

    def test_expand_short_url_and_proxy_redirect_ssrf(self) -> None:
        from unittest import mock as _mock
        orig_allow = se.ALLOW_PRIVATE_NET
        se.ALLOW_PRIVATE_NET = False
        try:
            with self.assertRaises(se.SSRFBlockedError):
                se.expand_short_url("http://127.0.0.1/secret")
            # Redirect from a shortener to an internal IP must be rejected before following.
            fake_resp = _mock.MagicMock()
            fake_resp.status = 302
            fake_resp.headers = {"Location": "http://127.0.0.1:6185/admin"}
            fake_pool = _mock.MagicMock()
            fake_pool.request.return_value = fake_resp
            with _mock.patch.object(se, "validate_public_url", side_effect=[None, se.SSRFBlockedError("blocked")]):
                with _mock.patch.object(se, "_get_pool", return_value=fake_pool):
                    with self.assertRaises(se.SSRFBlockedError):
                        se.expand_short_url("https://v.douyin.com/evil", proxy="http://127.0.0.1:7890")
            # Proxy-mode yt-dlp redirect hook must validate redirect target before following.
            se._YTDLP_SSRF_GUARD.check_redirect = True
            se._YTDLP_SSRF_GUARD.via_proxy = True
            try:
                with self.assertRaises(se.SSRFBlockedError):
                    se._guarded_urllib_redirect_request(
                        urllib.request.HTTPRedirectHandler(),
                        urllib.request.Request("https://example.com/start"),
                        None, 302, "Found", {}, "http://127.0.0.1:6185/internal",
                    )
            finally:
                se._YTDLP_SSRF_GUARD.check_redirect = False
                se._YTDLP_SSRF_GUARD.via_proxy = False
        finally:
            se.ALLOW_PRIVATE_NET = orig_allow

    def test_safe_https_handler_python312_and_urllib3_timeout_sentinel(self) -> None:
        from unittest import mock as _mock
        handler = se._SafeHTTPSHandler(context=se._SSL_CTX)
        # Simulate Python 3.12+ where HTTPSHandler._check_hostname was removed.
        if hasattr(handler, "_check_hostname"):
            delattr(handler, "_check_hostname")
        captured: dict[str, Any] = {}
        def fake_do_open(conn_cls: Any, req: Any, **kwargs: Any) -> str:
            captured["conn_cls"] = conn_cls
            captured["kwargs"] = kwargs
            return "ok"
        with _mock.patch.object(handler, "do_open", side_effect=fake_do_open):
            res = handler.https_open(urllib.request.Request("https://example.com/"))
        self.assertEqual(res, "ok")
        self.assertIs(captured["conn_cls"], se._SafeStdHTTPSConnection)
        self.assertIn("context", captured["kwargs"])
        self.assertNotIn("check_hostname", captured["kwargs"])

        # _safe_create_connection must accept non-numeric sentinel timeouts (e.g. urllib3 _DEFAULT_TIMEOUT)
        # and cap connect timeout to <=8s before restoring full read timeout.
        class _Sentinel:
            pass
        timeouts_seen: list[Any] = []
        fake_sock = _mock.MagicMock()
        fake_sock.settimeout.side_effect = lambda t: timeouts_seen.append(t)
        with _mock.patch.object(se.socket, "getaddrinfo", return_value=[(se.socket.AF_INET, se.socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]), \
             _mock.patch.object(se.socket, "socket", return_value=fake_sock):
            se._safe_create_connection(("example.com", 443), timeout=_Sentinel())
            self.assertEqual(timeouts_seen, [])
            se._safe_create_connection(("example.com", 443), timeout=45.0)
            self.assertEqual(timeouts_seen, [8.0, 45.0])

    def test_ytdlp_muxed_vs_dash_selection_and_remux(self) -> None:
        import subprocess, tempfile
        from unittest import mock as _mock

        # 1. Mixed YouTube-like formats: must pick muxed 360p H.264+AAC over silent 4K AV1.
        yt_info = {
            "title": "Demo Music Video",
            "uploader": "ChannelA",
            "description": "Official video",
            "webpage_url": "https://www.youtube.com/watch?v=demo1234567",
            "duration": 213,
            "view_count": 1500000,
            "like_count": 42000,
            "upload_date": "20260601",
            "thumbnail": "https://i.ytimg.com/vi/demo1234567/hqdefault.jpg",
            "formats": [
                {"format_id": "18", "ext": "mp4", "vcodec": "avc1.42001E", "acodec": "mp4a.40.2", "height": 360, "filesize": 11 << 20, "protocol": "https", "url": "https://cdn.example/muxed360.mp4", "http_headers": {"User-Agent": "fmtUA"}},
                {"format_id": "401", "ext": "mp4", "vcodec": "av01.0.12M.08", "acodec": "none", "height": 2160, "filesize": 240 << 20, "protocol": "https", "url": "https://cdn.example/silent4k.mp4"},
            ],
        }
        with _mock.patch.object(se.Extractor, "_ytdlp_info", return_value=yt_info):
            r = self.extractor._extract_ytdlp("https://youtu.be/demo1234567", "https://www.youtube.com/watch?v=demo1234567", "youtube", se._Ctx())
        self.assertEqual(r["platform"], "youtube")
        self.assertEqual(r["video"]["url"], "https://cdn.example/muxed360.mp4")
        self.assertEqual(r["video"]["headers"].get("User-Agent"), "fmtUA")
        self.assertIn("1.5M views", r["stats"])

        # 2. DASH-only formats (e.g. Bilibili fallback): NEVER return raw video-only .m4s directly;
        # instead emit X-Sidecar-Fetch=1 so fetch_media remuxes video+audio cleanly.
        dash_only_info = {
            "title": "DASH Only Clip",
            "uploader": "UPTest",
            "webpage_url": "https://www.bilibili.com/video/BV1xx411c7mD",
            "duration": 20,
            "formats": [
                {"format_id": "30232", "ext": "m4a", "vcodec": "none", "acodec": "mp4a.40.2", "filesize": 300 << 10, "protocol": "https", "url": "https://cdn.example/a.m4s"},
                {"format_id": "30016", "ext": "mp4", "vcodec": "avc1.64001E", "acodec": "none", "height": 360, "filesize": 1 << 20, "protocol": "https", "url": "https://cdn.example/v.m4s"},
                {"format_id": "100023", "ext": "mp4", "vcodec": "av01.0.08M.08", "acodec": "none", "height": 480, "filesize": 900 << 10, "protocol": "https", "url": "https://cdn.example/v_av1.m4s"},
            ],
        }
        with _mock.patch.object(se.Extractor, "_ytdlp_info", return_value=dash_only_info), \
             _mock.patch.object(se, "FFMPEG_BIN", se.FFMPEG_BIN or "/usr/bin/ffmpeg"):
            r_dash = self.extractor._extract_ytdlp("https://b23.tv/BV1xx411c7mD", "https://www.bilibili.com/video/BV1xx411c7mD", "bilibili", se._Ctx())
        self.assertEqual(r_dash["bvid"], "BV1xx411c7mD")
        self.assertEqual(r_dash["video"]["url"], "https://www.bilibili.com/video/BV1xx411c7mD")
        self.assertEqual(r_dash["video"]["headers"].get("X-Sidecar-Fetch"), "1")

        # 3. Real DASH remux via ffmpeg (and M3U8 rejection in fetch_media) when ffmpeg is available.
        if se.FFMPEG_BIN:
            with tempfile.TemporaryDirectory() as td:
                v_only = os.path.join(td, "v_only.mp4")
                a_only = os.path.join(td, "a_only.m4a")
                subprocess.run([se.FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y", "-f", "lavfi", "-i", "testsrc=duration=2:size=160x120:rate=10", "-c:v", "libx264", "-pix_fmt", "yuv420p", "-an", v_only], check=True, timeout=15)
                subprocess.run([se.FFMPEG_BIN, "-hide_banner", "-loglevel", "error", "-y", "-f", "lavfi", "-i", "sine=frequency=440:duration=2", "-c:a", "aac", "-vn", a_only], check=True, timeout=15)
                with open(v_only, "rb") as vf, open(a_only, "rb") as af:
                    v_bytes, a_bytes = vf.read(), af.read()

                def dash_handle(h: http.server.BaseHTTPRequestHandler) -> None:
                    if h.path == "/v.mp4":
                        h.send_response(200); h.send_header("Content-Type", "video/mp4"); h.send_header("Content-Length", str(len(v_bytes))); h.end_headers(); h.wfile.write(v_bytes)
                    elif h.path == "/a.m4a":
                        h.send_response(200); h.send_header("Content-Type", "audio/mp4"); h.send_header("Content-Length", str(len(a_bytes))); h.end_headers(); h.wfile.write(a_bytes)
                    elif h.path == "/playlist.m3u8":
                        body = b"#EXTM3U\n#EXT-X-VERSION:3\n"
                        h.send_response(200); h.send_header("Content-Type", "application/vnd.apple.mpegurl"); h.send_header("Content-Length", str(len(body))); h.end_headers(); h.wfile.write(body)
                    else:
                        _send_json(h, {}, 404)

                mock_srv = self.start_mock(dash_handle)
                fake_info = {
                    "duration": 2,
                    "formats": [
                        {"format_id": "a1", "ext": "m4a", "vcodec": "none", "acodec": "mp4a.40.2", "filesize": len(a_bytes), "protocol": "http", "url": mock_srv.url + "/a.m4a"},
                        {"format_id": "v1", "ext": "mp4", "vcodec": "avc1.64001E", "acodec": "none", "height": 120, "filesize": len(v_bytes), "protocol": "http", "url": mock_srv.url + "/v.mp4"},
                    ],
                }
                orig_yt = se.yt_dlp
                se.yt_dlp = object()  # non-None sentinel since _ytdlp_info is mocked
                try:
                    with _mock.patch.object(se.Extractor, "_ytdlp_info", return_value=fake_info):
                        remuxed, ct, _ = self.extractor.fetch_media({"kind": "video", "url": mock_srv.url + "/playlist.m3u8", "headers": {"X-Sidecar-Fetch": "1"}, "max_bytes": 5 << 20})
                    self.assertEqual(ct, "video/mp4")
                    out_mp4 = os.path.join(td, "remuxed.mp4")
                    with open(out_mp4, "wb") as f:
                        f.write(remuxed)
                    dur, w, h_dim, has_audio = se.Extractor._ffprobe_info(out_mp4)
                    self.assertGreater(w, 0)
                    self.assertGreater(h_dim, 0)
                    self.assertTrue(has_audio)
                    self.assertGreater(dur, 1.0)
                finally:
                    se.yt_dlp = orig_yt

    def test_bilibili_dynamic_and_xhs_browser_ua_fallback(self) -> None:
        from unittest import mock as _mock
        with _mock.patch.object(self.extractor, "_bili_opus", return_value=se.make_result("bilibili", "u", title="dyn ok")) as m_op:
            res = self.extractor._extract_bilibili("u", "https://m.bilibili.com/dynamic/1285347964994191382", se._Ctx(), {})
        self.assertEqual(res["title"], "dyn ok")
        self.assertEqual(m_op.call_args.args[1], "1285347964994191382")

        # Xiaohongshu falls back to BROWSER_UA even without cookie when MOBILE_UA returns empty shell,
        # and prefers H.264 stream fitting within max bytes (with backupUrls support).
        seen_uas: list[str] = []
        desktop_html = (
            '<script>window.__INITIAL_STATE__ = {"note":{"noteDetailMap":{"6b2cc977000000001300b8dd":{'
            '"note":{"noteId":"6b2cc977000000001300b8dd","title":"桌面端回退视频","desc":"正文","type":"video",'
            '"user":{"nickname":"博主X"},"video":{"capa":{"duration":18},"media":{"stream":{"h264":['
            '{"masterUrl":"https://sns-video.xhscdn.com/big.mp4","height":1080,"size":45000000},'
            '{"masterUrl":"","backupUrls":["https://sns-video.xhscdn.com/fit720.mp4"],"height":720,"size":8000000}'
            ']}}}}}}}}; </script>'
        )
        def fake_html(self_ctx: Any, url: str, hdrs: dict[str, str] | None = None, **kw: Any) -> str:
            ua = (hdrs or {}).get("User-Agent", "")
            seen_uas.append(ua)
            return "<html><title>小红书</title></html>" if ua == se.MOBILE_UA else desktop_html
        with _mock.patch.object(se._Ctx, "html", fake_html):
            rx = self.extractor._extract_xiaohongshu(
                "https://www.xiaohongshu.com/explore/6b2cc977000000001300b8dd?xsec_token=tok",
                "https://www.xiaohongshu.com/explore/6b2cc977000000001300b8dd?xsec_token=tok",
                se._Ctx(),
                {},
            )
        self.assertEqual(seen_uas, [se.MOBILE_UA, se.BROWSER_UA])
        self.assertEqual(rx["title"], "桌面端回退视频")
        self.assertEqual(rx["video"]["url"], "https://sns-video.xhscdn.com/fit720.mp4")


if __name__ == "__main__":
    unittest.main()
