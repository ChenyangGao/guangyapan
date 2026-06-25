#!/usr/bin/env python3
# encoding: utf-8

__all__ = ["check_response", "GuangyaPanClient"]

from collections.abc import (
    AsyncIterable, Awaitable, Buffer, Callable, Coroutine, Iterable, 
)
from datetime import datetime
from hashlib import md5
from inspect import isawaitable
from os import fsdecode, fstat, PathLike
from os.path import basename
from tempfile import TemporaryFile
from typing import cast, overload, Any, Literal, Self
from uuid import uuid4

from asynctools import ensure_async
from dicttools import KeyLowerDict
from errno2 import errno
from filewrap import copyfileobj, copyfileobj_async, SupportsRead
from hashtools import file_digest, file_digest_async
from http_request import SupportsGeturl
from iterutils import run_gen_step
from property import locked_cacheproperty
from yarl import URL

from .exception import GuangyaPanOSError, GuangyaPanAuthenticationError


def get_request(request_kwargs: dict, /) -> Callable:
    request_kwargs.setdefault("method", "POST")
    request = request_kwargs.pop("request", None)
    if request is None:
        from urllib3_future_request import request
    request_kwargs.setdefault("parse", True)
    request_kwargs.setdefault("raise_for_status", False)
    if payload := request_kwargs.pop("payload", None):
        if request_kwargs.get("method", "").upper() in ("POST", "PUT"):
            if isinstance(payload, dict):
                request_kwargs.setdefault("json", payload)
            else:
                request_kwargs.setdefault("data", payload)
        else:
            request_kwargs.setdefault("params", payload)
    return request


@overload
def check_response(resp: dict, /) -> dict:
    ...
@overload
def check_response(resp: Awaitable[dict], /) -> Coroutine[Any, Any, dict]:
    ...
def check_response(resp: dict | Awaitable[dict], /) -> dict | Coroutine[Any, Any, dict]:
    """检测某个接口的响应，如果成功则直接返回，否则根据具体情况抛出一个异常，基本上是 OSError 子类的实例
    """
    def check(resp, /) -> dict:
        if not isinstance(resp, dict) or resp.get("error"):
            raise GuangyaPanOSError(errno.EIO, resp)
        if (msg := resp.get("msg")) and msg != "success":
            raise GuangyaPanOSError(errno.EIO, resp)
        return resp
    if isawaitable(resp):
        async def check_await() -> dict:
            return check(await resp)
        return check_await()
    else:
        return check(resp)


class GuangyaPanClient:

    def __init__(self, token: str = "", /, refresh_token: str = ""):
        token = token.removeprefix("Bearer ")
        if token and len(token) < 100:
            refresh_token = token
            token = ""
        self.token = token
        self.refresh_token = refresh_token

    def __repr__(self, /) -> str:
        cls = type(self)
        return f"<{cls.__module__}.{cls.__qualname__}(client_id={self.client_id!r}) at {hex(id(self))}>"

    @locked_cacheproperty
    def headers(self, /) -> KeyLowerDict[str, str]:
        """公用请求头
        """
        return KeyLowerDict[str, str]({
            "accept": "*/*", 
            "accept-encoding": "gzip, deflate, br, zstd", 
            "connection": "keep-alive", 
            "user-agent": "Mozilla/5.0", 
        })

    @locked_cacheproperty
    def client_id(self, /) -> str:
        if token := self.token:
            from base64 import b64decode
            from orjson import loads
            return loads(b64decode(token.split(".", 2)[1]))["aud"]
        return "aMe-8VSlkrbQXpUR"

    def request(
        self, 
        /, 
        url: str, 
        payload: Any = None, 
        method: str = "POST", 
        *, 
        request: None | Callable = None, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ):
        """执行网络请求

        :param url:     HTTP 的请求链接
        :param method:  HTTP 的请求方法
        :param payload: HTTP 的请求载体

            - ``method`` 为 "POST" 或 "PUT" 时，如果是 dict，则视为 ``json``，否则视为 ``data``
            - ``method`` 为其它值时，视为 ``params``

        :param request: HTTP 请求调用，如果为 None，则用默认设置
            如果传入调用，则必须至少能接受以下几个关键词参数（如果接收到了不用的参数，也要能自动忽略）：

            - url:     HTTP 的请求链接
            - method:  HTTP 的请求方法
            - params:  HTTP 的请求链接附加的查询参数
            - data:    HTTP 的请求体
            - json:    JSON 数据（往往未被序列化）作为请求体
            - files:   要用 multipart 上传的若干文件
            - headers: HTTP 的请求头
            - follow_redirects: 是否跟进重定向，默认值为 True
            - raise_for_status: 是否对响应码 >= 400 时抛出异常
            - parse:   解析 HTTP 响应的方法，默认会构建一个 Callable，会把响应的字节数据视为 JSON 进行反序列化解析

                - 如果为 None，则直接把响应对象返回
                - 如果为 ...(Ellipsis)，则把响应对象关闭后将其返回
                - 如果为 True，则根据响应头来确定把响应得到的字节数据解析成何种格式（反序列化），请求也会被自动关闭
                - 如果为 False，则直接返回响应得到的字节数据，请求也会被自动关闭
                - 如果为 Callable，则使用此调用来解析数据，接受 1-2 个位置参数，并把解析结果返回给 `request` 的调用者，请求也会被自动关闭
                    - 如果只接受 1 个位置参数，则把响应对象传给它
                    - 如果能接受 2 个位置参数，则把响应对象和响应得到的字节数据（响应体）传给它

        :param async_: 是否异步
        :param request_kwargs: 其余请求参数

        :return: 直接返回 `request` 执行请求后的返回值

        .. note:: 
            `request` 可以由不同的请求库来提供，下面是封装了一些模块

            1. `httpcore_request <https://pypi.org/project/httpcore_request/>`_，由 `httpcore <https://pypi.org/project/httpcore/>`_ 封装，支持同步和异步请求

                .. code:: python

                    from httpcore_request import request

            2. `httpx_request <https://pypi.org/project/httpx_request/>`_，由 `httpx <https://pypi.org/project/httpx/>`_ 封装，支持同步和异步请求

                .. code:: python

                    from httpx_request import request

            3. `http_client_request <https://pypi.org/project/http_client_request/>`_，由 `http.client <https://docs.python.org/3/library/http.client.html>`_ 封装，支持同步请求

                .. code:: python

                    from http_client_request import request

            4. `python-urlopen <https://pypi.org/project/python-urlopen/>`_，由 `urllib.request.urlopen <https://docs.python.org/3/library/urllib.request.html#urllib.request.urlopen>`_ 封装，支持同步请求

                .. code:: python

                    from urlopen import request

            5. `urllib3_request <https://pypi.org/project/urllib3_request/>`_，由 `urllib3 <https://pypi.org/project/urllib3/>`_ 封装，支持同步请求

                .. code:: python

                    from urllib3_request import request

            6. `requests_request <https://pypi.org/project/requests_request/>`_，由 `requests <https://pypi.org/project/requests/>`_ 封装，支持同步请求

                .. code:: python

                    from requests_request import request

            7. `aiohttp_client_request <https://pypi.org/project/aiohttp_client_request/>`_，由 `aiohttp <https://pypi.org/project/aiohttp/>`_ 封装，支持异步请求

                .. code:: python

                    from aiohttp_client_request import request

            8. `blacksheep_client_request <https://pypi.org/project/blacksheep_client_request/>`_，由 `blacksheep <https://pypi.org/project/blacksheep/>`_ 封装，支持异步请求

                .. code:: python

                    from blacksheep_client_request import request

            9. `asks_request <https://pypi.org/project/asks_request/>`_，由 `asks <https://pypi.org/project/asks/>`_ 封装，支持异步请求

                .. code:: python

                    from asks_request import request

            10. `pycurl_request <https://pypi.org/project/pycurl_request/>`_，由 `pycurl <https://pypi.org/project/pycurl/>`_ 封装，支持同步请求

                .. code:: python

                    from pycurl_request import request

            11. `curl_cffi_request <https://pypi.org/project/curl_cffi_request/>`_，由 `curl_cffi <https://pypi.org/project/curl_cffi/>`_ 封装，支持同步和异步请求

                .. code:: python

                    from curl_cffi_request import request

            12. `aiosonic_request <https://pypi.org/project/aiosonic_request/>`_，由 `aiosonic <https://pypi.org/project/aiosonic/>`_ 封装，支持异步请求

                .. code:: python

                    from aiosonic_request import request

            13. `tornado_client_request <https://pypi.org/project/tornado_client_request/>`_，由 `tornado <https://www.tornadoweb.org/en/latest/httpclient.html>`_ 封装，支持同步和异步请求

                .. code:: python

                    from tornado_client_request import request

            14. `urllib3_future_request <https://pypi.org/project/urllib3_future_request/>`_，由 `urllib3.future <https://urllib3future.readthedocs.io/en/latest/>`_ 封装，支持同步和异步请求

                .. code:: python

                    from urllib3_future_request import request

            15. `niquests_request <https://pypi.org/project/niquests_request/>`_，由 `niquests <https://niquests.readthedocs.io/en/latest/>`_ 封装，支持同步和异步请求

                .. code:: python

                    from niquests_request import request
        """
        request_kwargs.update(url=url, payload=payload, method=method, request=request)
        request = get_request(request_kwargs)
        headers = self.headers.copy()
        headers.update(request_kwargs.pop("headers", None) or ())
        if "authorization" not in headers and (token := self.token):
            headers["authorization"] = "Bearer " + token
        return request(headers=headers, async_=async_, **request_kwargs)

    @overload
    def login_with_app(
        self, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def login_with_app(
        self, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def login_with_app(
        self, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """扫码自动授权登录

        :param client_id: AppID
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应
        """
        def gen_step():
            resp = yield self.auth_code(client_id, async_=async_, **request_kwargs)
            device_code = resp["device_code"]
            resp = yield self.user_authorize(
                {
                    "user_code": resp["user_code"], 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("error"):
                return resp
            return self.auth_token(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:device_code", 
                    "device_code": device_code, 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
        return run_gen_step(gen_step, async_)

    @overload
    @classmethod
    def login_with_phone(
        cls, 
        /, 
        phone_number: str, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @classmethod
    def login_with_phone(
        cls, 
        /, 
        phone_number: str, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @classmethod
    def login_with_phone(
        cls, 
        /, 
        phone_number: str, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """手机验证码登录

        :param phone_number: 手机号，可以 +86
        :param client_id: AppID
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应
        """
        def gen_step():
            resp = yield cls.auth_captcha_init(
                {
                    "meta": {"phone_number": phone_number}, 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("error"):
                return resp
            resp = yield cls.auth_verification(
                {
                    "phone_number": phone_number, 
                    "captcha_token": resp["captcha_token"], 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("error"):
                return resp
            vcode = input("请输入验证码:")
            resp = yield cls.auth_verification_verify(
                {
                    "verification_id": resp["verification_id"], 
                    "verification_code": vcode, 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
            return cls.auth_signin(
                {
                    "verification_code": vcode, 
                    "verification_token": resp["verification_token"], 
                    "username": phone_number, 
                    "client_id": client_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
        return run_gen_step(gen_step, async_)

    @overload
    @classmethod
    def login_with_qrcode(
        cls, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @classmethod
    def login_with_qrcode(
        cls, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @classmethod
    def login_with_qrcode(
        cls, 
        /, 
        client_id: str = "aMe-8VSlkrbQXpUR", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """扫码登录

        :param client_id: AppID
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应
        """
        def gen_step():
            resp = yield cls.auth_code(
                client_id, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("error"):
                return resp
            from os import isatty
            from qrcode import QRCode # type: ignore
            qr = QRCode(border=1)
            qr.add_data(resp["verification_uri_complete"])
            qr.print_ascii(tty=isatty(1))
            device_code = resp["device_code"]
            i = 1
            while True:
                resp = yield cls.auth_token(
                    {
                        "grant_type": "urn:ietf:params:oauth:grant-type:device_code", 
                        "device_code": device_code, 
                        "client_id": client_id, 
                    }, 
                    async_=async_, 
                    **request_kwargs, 
                )
                if resp.get("error") != "authorization_pending":
                    return resp
                print(f"\r[{datetime.now()}] authorization_pending: {i}", end="", flush=True)
                i += 1
        return run_gen_step(gen_step, async_)

    @overload
    def login_another_app(
        self, 
        /, 
        client_id: str = "", 
        replace: bool | Self = False, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> Self:
        ...
    @overload
    def login_another_app(
        self, 
        /, 
        client_id: str = "", 
        replace: bool | Self = False, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, Self]:
        ...
    def login_another_app(
        self, 
        /, 
        client_id: str = "", 
        replace: bool | Self = False, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> Self | Coroutine[Any, Any, Self]:
        """扫码登录某个设备

        :param client_id: AppID
        :param replace: 替换某个 ``GuangyaPanClient`` 对象的 ``token`` 和 ``refresh_token``

            - 如果为 ``GuangyaPanClient``, 则更新到此对象
            - 如果为 True，则更新到 `self`
            - 如果为 False，否则返回新的 ``GuangyaPanClient`` 对象

        :param async_: 是否异步
        :param request_kwargs: 其余请求参数

        :return: 客户端实例
        """
        client_id = client_id or self.client_id
        def gen_step():
            resp = yield self.login_with_app(
                client_id, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("error"):
                raise GuangyaPanAuthenticationError(errno.EAUTH, resp)
            if isinstance(replace, GuangyaPanClient):
                inst = replace
            elif replace:
                inst = self
            else:
                inst = type(self)()
            inst.token = resp["access_token"]
            inst.refresh_token = resp["refresh_token"]
            inst.client_id = client_id
            inst.credentials = resp
            return inst
        return run_gen_step(gen_step, async_)

    @overload
    def login(
        self, 
        /, 
        phone_number: str = "", 
        client_id: str = "", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> Self:
        ...
    @overload
    def login(
        self, 
        /, 
        phone_number: str = "", 
        client_id: str = "", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, Self]:
        ...
    def login(
        self, 
        /, 
        phone_number: str = "", 
        client_id: str = "", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> Self | Coroutine[Any, Any, Self]:
        """登录

        :param phone_number: 手机号，可以 +86，如果不提供则将会扫码登录
        :param client_id: AppID
        :param async_: 是否异步
        :param request_kwargs: 其余请求参数

        :return: 客户端实例
        """
        client_id = client_id or self.client_id
        def gen_step():
            if phone_number:
                resp = yield self.login_with_phone(
                    phone_number, 
                    client_id=client_id, 
                    async_=async_, 
                    **request_kwargs, 
                )
            else:
                resp = yield self.login_with_qrcode(
                    client_id, 
                    async_=async_, 
                    **request_kwargs, 
                )
            if resp.get("error"):
                raise GuangyaPanAuthenticationError(errno.EAUTH, resp)
            self.token = resp["access_token"]
            self.refresh_token = resp["refresh_token"]
            self.client_id = client_id
            self.credentials = resp
            return self
        return run_gen_step(gen_step, async_)

    @overload
    def refresh_access_token(
        self, 
        /, 
        refresh_token: str = "", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def refresh_access_token(
        self, 
        /, 
        refresh_token: str = "", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def refresh_access_token(
        self, 
        /, 
        refresh_token: str = "", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """刷新 access_token 和 refresh_token

        :param refresh_token: 刷新令牌，如果不提供，则用 ``self.refresh_token``
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应
        """
        refresh_token = refresh_token or self.refresh_token
        def gen_step():
            if refresh_token:
                resp = yield self.auth_token(
                    refresh_token, 
                    async_=async_, 
                    **request_kwargs, 
                )
                self.token = resp["access_token"]
                self.refresh_token = resp["refresh_token"]
                self.credentials = resp
                return resp
            else:
                yield self.login_another_app(
                    replace=True, 
                    async_=async_, 
                    **request_kwargs, 
                )
                return self.credentials
        return run_gen_step(gen_step, async_)

    @overload
    def app_client_id_info(
        self, 
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def app_client_id_info(
        self, 
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def app_client_id_info(
        self, 
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """某个 clientId 的相关信息

        POST https://api.guangyapan.com/misc/v1/query_client_id_info

        :payload:
            - clientId: str = "aMe-8VSlkrbQXpUR"
        """
        api = "https://api.guangyapan.com/misc/v1/query_client_id_info"
        if isinstance(payload, str):
            payload = {"clientId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def app_global_config(
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def app_global_config(
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def app_global_config(
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取网盘的各种身份的权益

        POST https://api.guangyapan.com/misc/v1/get_global_config
        """
        api = "https://api.guangyapan.com/misc/v1/get_global_config"
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_captcha_init(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_captcha_init(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_captcha_init(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """预备发送验证码

        POST https://account.guangyapan.com/v1/shield/captcha/init

        :payload:
            - meta: {phone_number: str}
            - client_id: str = "aMe-8VSlkrbQXpUR"
            - action: str = "POST:/v1/auth/verification"
            - device_id: str = "0"*32
        """
        api = "https://account.guangyapan.com/v1/shield/captcha/init"
        if isinstance(payload, str):
            payload = {"meta": {"phone_number": payload}}
        request_kwargs["payload"] = {
            "action": "POST:/v1/auth/verification", 
            "client_id": "aMe-8VSlkrbQXpUR", 
            "device_id": "0"*32, 
            **payload, 
        }
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_code(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_code(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_code(
        payload: str | dict = "aMe-8VSlkrbQXpUR", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """产生二维码

        POST https://account.guangyapan.com/v1/auth/device/code

        :payload:
            - client_id: str = "aMe-8VSlkrbQXpUR"
            - scope: str = "user"
        """
        api = "https://account.guangyapan.com/v1/auth/device/code"
        if isinstance(payload, str):
            payload = {"client_id": payload}
        payload.setdefault("scope", "user")
        request_kwargs["payload"] = payload
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    def auth_revoke(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def auth_revoke(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def auth_revoke(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """退出登录

        POST https://account.guangyapan.com/v1/auth/revoke

        :payload:
            - token: str 💡 访问令牌，如果携带 "authorization"，可以不传
        """
        api = "https://account.guangyapan.com/v1/auth/revoke"
        if isinstance(payload, str):
            payload = {"token": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_signin(
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_signin(
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_signin(
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """手机号登录

        POST https://account.guangyapan.com/v1/auth/signin

        :payload:
            - verification_code: str
            - verification_token: str 💡 验证码
            - username: str = ""
            - client_id: str = "aMe-8VSlkrbQXpUR"
        """
        api = "https://account.guangyapan.com/v1/auth/signin"
        payload.setdefault("client_id", "aMe-8VSlkrbQXpUR")
        request_kwargs["payload"] = payload
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_token(
        payload: str | dict, 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_token(
        payload: str | dict, 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_token(
        payload: str | dict, 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """使用 refresh_token 来获取新的 access_token 和 refresh_token

        POST https://account.guangyapan.com/v1/auth/token

        .. note::
            获取新的以后 refresh_token 后，旧的并不会失效，重新请求，还能获得一样的结果（幂等性）

        :payload:
            - refresh_token: str
            - client_id: str = "aMe-8VSlkrbQXpUR"
            - device_code: str = ""
            - grant_type: str = "refresh_token"
        """
        api = "https://account.guangyapan.com/v1/auth/token"
        if isinstance(payload, str):
            payload = {"refresh_token": payload}
        request_kwargs["payload"] = {"client_id": "aMe-8VSlkrbQXpUR", "grant_type": "refresh_token", **payload}
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    def auth_token_introspect(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def auth_token_introspect(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def auth_token_introspect(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取 token 相关的用户信息

        GET https://account.guangyapan.com/v1/auth/token/introspect

        :payload:
            - token: str 💡 访问令牌，如果携带 "authorization"，可以不传
        """
        api = "https://account.guangyapan.com/v1/auth/token/introspect"
        if isinstance(payload, str):
            payload = {"token": payload}
        return self.request(api, payload, method="GET", async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_verification(
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_verification(
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_verification(
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """发送验证码

        POST https://account.guangyapan.com/v1/auth/verification

        :payload:
            - captcha_token: str
            - phone_number: str
            - client_id: str = "aMe-8VSlkrbQXpUR"
            - target: str = "ANY"
        """
        api = "https://account.guangyapan.com/v1/auth/verification"
        request_kwargs["payload"] = {
            "client_id": "aMe-8VSlkrbQXpUR", 
            "target": "ANY", 
            **payload, 
        }
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    @staticmethod
    def auth_verification_verify(
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    @staticmethod
    def auth_verification_verify(
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    @staticmethod
    def auth_verification_verify(
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """验证验证码

        POST https://account.guangyapan.com/v1/auth/verification/verify

        :payload:
            - verification_id: str
            - verification_code: str 💡 验证码
            - client_id: str = "aMe-8VSlkrbQXpUR"
        """
        api = "https://account.guangyapan.com/v1/auth/verification/verify"
        payload.setdefault("client_id", "aMe-8VSlkrbQXpUR")
        request_kwargs["payload"] = payload
        request = get_request(request_kwargs)
        return request(api, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_resolve_res(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_resolve_res(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_resolve_res(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """云添加：解析链接，获取文件列表

        POST https://api.guangyapan.com/cloudcollection/v1/resolve_res

        :payload:
            - url: str
        """
        api = "https://api.guangyapan.com/cloudcollection/v1/resolve_res"
        if isinstance(payload, str):
            payload = {"url": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_resolve_torrent(
        self, 
        file: ( Buffer | str | PathLike | SupportsRead | Iterable[Buffer] ), 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_resolve_torrent(
        self, 
        file: ( Buffer | str | PathLike | SupportsRead | Iterable[Buffer] | AsyncIterable[Buffer] ), 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_resolve_torrent(
        self, 
        file: ( Buffer | str | PathLike | SupportsRead | Iterable[Buffer] | AsyncIterable[Buffer] ), 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """云添加：解析磁力链接，获取文件列表

        POST https://api.guangyapan.com/cloudcollection/v1/resolve_torrent

        .. note::
            如果要添加此种子，其实是添加它的磁力链接，也就是用 "magnet:?xt=urn:btih:" 拼接响应中的 "infoHash" 字段的值

        :payload:
            - torrent: str
        """
        api = "https://api.guangyapan.com/cloudcollection/v1/resolve_torrent"
        if isinstance(file, (str, PathLike)):
            file = open(file, "rb")
        return self.request(api, files={"torrent": file}, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_task_create(
        self, 
        payload: str | dict,  
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_task_create(
        self, 
        payload: str | dict,  
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_task_create(
        self, 
        payload: str | dict,  
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """创建云添加任务

        POST https://api.guangyapan.com/cloudcollection/v1/create_task

        .. note::
            支持 http、https、ftp、thunder、磁力链、ed2k（电驴）、光鸭云盘链接、云盘口令 等链接

        .. note::
            可以借助云添加来迁移 115 的文件，获取 115 的直链时，"user-agent" 头使用 "Mozilla/5.0 (Linux; Android) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/34.0.1847.131 Safari/537.36"

        :payload:
            - url: str
            - parentId: str = ""
            - newName: str = "" 💡 新建目录名
            - fileIndexes: list[int] = [] 💡 解析种子或磁力链接后得到文件列表里的索引，从 0 开始
        """
        api = "https://api.guangyapan.com/cloudcollection/v1/create_task"
        if isinstance(payload, str):
            payload = {"url": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_task_delete(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_task_delete(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_task_delete(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """删除云添加任务

        POST https://api.guangyapan.com/cloudcollection/v2/delete_task

        :payload:
            - taskIds: list[str] = [] 💡 任务 id 列表：
            - status: list[int] = []  💡 状态列表：0:等待中 1:进行中 2:已完成 3:重试中 4:似乎等于1 5:部分完成或添加失败
        """
        api = "https://api.guangyapan.com/cloudcollection/v2/delete_task"
        if isinstance(payload, str):
            payload = {"taskIds": [payload]}
        elif isinstance(payload, int):
            payload = {"status": [payload]}
        elif not isinstance(payload, dict):
            ls_status: list[int] = []
            ls_taskid: list[str] = []
            for item in payload:
                if isinstance(item, int):
                    ls_status.append(item)
                else:
                    ls_taskid.append(item)
            payload = {"taskIds": ls_taskid, "status": ls_status}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_task_list(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_task_list(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_task_list(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """云添加：解析磁力链接，获取文件列表

        POST https://api.guangyapan.com/cloudcollection/v1/list_task

        :payload:
            - taskIds: list[str] = [] 💡 任务 id 列表：
            - status: list[int] = []  💡 状态列表：0:等待中 1:进行中 2:已完成 3:重试中 4:似乎等于1 5:部分完成或添加失败
            - page: int = 0           💡 页号，从 0 开始
            - pageSize: int = 100     💡 分页大小
        """
        api = "https://api.guangyapan.com/cloudcollection/v1/list_task"
        if isinstance(payload, str):
            payload = {"taskIds": [payload]}
        elif isinstance(payload, int):
            payload = {"status": [payload]}
        elif not isinstance(payload, dict):
            ls_status: list[int] = []
            ls_taskid: list[str] = []
            for item in payload:
                if isinstance(item, int):
                    ls_status.append(item)
                else:
                    ls_taskid.append(item)
            payload = {"taskIds": ls_taskid, "status": ls_status}
        cast(dict, payload).setdefault("pageSize", 100)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def cloudcollection_task_retry(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def cloudcollection_task_retry(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def cloudcollection_task_retry(
        self, 
        payload: int | Iterable[int] | str | Iterable[int | str] | dict,  
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """重试云添加任务

        POST https://api.guangyapan.com/cloudcollection/v2/retry_task

        :payload:
            - taskIds: list[str] = [] 💡 任务 id 列表：
            - status: list[int] = []  💡 状态列表：0:等待中 1:进行中 2:已完成 3:重试中 4:似乎等于1 5:部分完成或添加失败
        """
        api = "https://api.guangyapan.com/cloudcollection/v2/retry_task"
        if isinstance(payload, str):
            payload = {"taskIds": [payload]}
        elif isinstance(payload, int):
            payload = {"status": [payload]}
        elif not isinstance(payload, dict):
            ls_status: list[int] = []
            ls_taskid: list[str] = []
            for item in payload:
                if isinstance(item, int):
                    ls_status.append(item)
                else:
                    ls_taskid.append(item)
            payload = {"taskIds": ls_taskid, "status": ls_status}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def download_create_packaging_task(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def download_create_packaging_task(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def download_create_packaging_task(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """创建打包下载任务

        POST https://api.guangyapan.com/scheduler/v1/create_packaging_task

        :payload:
            - fileIds: list[str]
            - accessToken: str = "" 💡 如果来自分享链接，则需要携带
        """
        api = "https://api.guangyapan.com/scheduler/v1/create_packaging_task"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def download_query_packaging_task(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def download_query_packaging_task(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def download_query_packaging_task(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """创建打包下载任务

        POST https://api.guangyapan.com/scheduler/v1/query_packaging_task

        .. note::
            当响应数据中 jsonpath 路径为 '$.data.task.status' 的值为 4，则说明打包成功，并有一个下载链接，jsonpath 为 '$.data.signedURL'

        :payload:
            - taskId: str
            - accessToken: str = "" 💡 如果来自分享链接，则需要携带
        """
        api = "https://api.guangyapan.com/scheduler/v1/query_packaging_task"
        if isinstance(payload, str):
            payload = {"taskId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def download_url(
        self, 
        file_id: str, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> str:
        ...
    @overload
    def download_url(
        self, 
        file_id: str, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, str]:
        ...
    def download_url(
        self, 
        file_id: str, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> str | Coroutine[Any, Any, str]:
        """获取下载链接

        :param file_id: 文件 id
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 下载链接
        """
        def gen_step():
            resp = yield self.download_url_info(
                file_id, 
                async_=async_, 
                **request_kwargs, 
            )
            check_response(resp)
            return resp["data"]["signedURL"]
        return run_gen_step(gen_step, async_)

    @overload
    def download_url_info(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def download_url_info(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def download_url_info(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取下载链接

        POST https://api.guangyapan.com/userres/v1/get_res_download_url

        :payload:
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/get_res_download_url"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def download_vod_url(
        self, 
        file_id: str, 
        /, 
        gcid: str = "", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> str:
        ...
    @overload
    def download_vod_url(
        self, 
        file_id: str, 
        /, 
        gcid: str = "", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, str]:
        ...
    def download_vod_url(
        self, 
        file_id: str, 
        /, 
        gcid: str = "", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> str | Coroutine[Any, Any, str]:
        """获取下载链接

        :param file_id: 文件 id
        :param gcid: 和最初上传有关的一个 id
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 下载链接
        """
        def gen_step():
            nonlocal gcid
            if not gcid:
                resp = yield self.fs_detail(
                    file_id, 
                    async_=async_, 
                    **request_kwargs, 
                )
                check_response(resp)
                gcid = resp["data"]["fileInfo"]["gcid"]
            resp = yield self.download_vod_url_info(
                {"fileId": file_id, "gcid": gcid}, 
                async_=async_, 
                **request_kwargs, 
            )
            check_response(resp)
            return resp["data"]["signedURL"]
        return run_gen_step(gen_step, async_)

    @overload
    def download_vod_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def download_vod_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def download_vod_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取 m3u8 文件链接

        POST https://api.guangyapan.com/userres/v1/file/get_vod_download_url

        :payload:
            - fileId: str
            - gcid: str
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_vod_download_url"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_clear_recycle_bin(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_clear_recycle_bin(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_clear_recycle_bin(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """清空回收站

        POST https://api.guangyapan.com/userres/v1/file/clear_recycle_bin

        .. note::
            任务会提交到后台执行
        """
        api = "https://api.guangyapan.com/userres/v1/file/clear_recycle_bin"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def fs_compress(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_compress(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_compress(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """解压到网盘

        POST https://api.guangyapan.com/userres/v1/decompress_files

        .. note::
            任务会提交到后台执行

        :payload:
            - fileId: str               💡 压缩包文件 id
            - password: str = ""        💡 解压密码
            - filePaths: list[str] = [] 💡 被解压的文件路径列表，为空则是全部
            - toFileId: str = ""        💡 解压到目录 id
        """
        api = "https://api.guangyapan.com/userres/v1/decompress_files"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_compress_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_compress_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_compress_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """解压任务进度

        POST https://api.guangyapan.com/userres/v1/query_decompress_status

        .. note::
            响应数据中 "status" 字段：1:进行中 2:完成

        :payload:
            - taskId: str
        """
        api = "https://api.guangyapan.com/userres/v1/query_decompress_status"
        if isinstance(payload, str):
            payload = {"taskId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_compress_file_list(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_compress_file_list(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_compress_file_list(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """压缩包内的文件列表

        POST https://api.guangyapan.com/userres/v1/get_compress_file_list

        :payload:
            - fileId: str         💡 压缩包文件 id
            - password: str = ""  💡 解压密码
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
            - fullPath: str = ""  💡 路径，前面不用加斜杠 /
        """
        api = "https://api.guangyapan.com/userres/v1/get_compress_file_list"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_copy(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_copy(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_copy(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """复制文件或目录

        POST https://api.guangyapan.com/userres/v1/file/copy_file

        .. note::
            任务会提交到后台执行

        :payload:
            - fileIds: list[str]
            - parentId: str = ""
        """
        api = "https://api.guangyapan.com/userres/v1/file/copy_file"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """删除文件或目录

        POST https://api.guangyapan.com/userres/v1/file/delete_file

        .. note::
            任务会提交到后台执行。如果文件在网盘，执行后在回收站；如果在回收站，执行后就永久删除了。

        :payload:
            - fileIds: list[str]
        """
        api = "https://api.guangyapan.com/userres/v1/file/delete_file"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_detail(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_detail(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_detail(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取文件或目录详情

        POST https://api.guangyapan.com/userres/v1/file/get_file_detail

        :payload:
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_file_detail"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_direct_link_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_direct_link_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_direct_link_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """启用直链空间

        POST https://api.guangyapan.com/userres/v1/set_direct_link

        :payload:
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/set_direct_link"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_direct_link_unset(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_direct_link_unset(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_direct_link_unset(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """禁用直链空间

        POST https://api.guangyapan.com/userres/v1/unset_direct_link

        :payload:
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/unset_direct_link"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_file_page_data(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_file_page_data(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_file_page_data(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """罗列文件列表

        POST https://api.guangyapan.com/userres/v1/file/get_file_page_data

        .. note::
            我并没有搞懂这个接口到底是干嘛用的

        :payload:
            - fileId: str          💡 目录 id，不能为空
            - fileTypes: list[int] = [1,2,3,4,5,6,7,8,9,10,11] 💡 筛选文件类型，不能为空：1:图片 2:视频 3:音频 4:文档 5:压缩包 8:安装包 9:BT种子 6,7,10,11:其它
            - page: int = 0        💡 页号，从 0 开始
            - pageSize: int = 100  💡 分页大小
            - orderBy: int = <default> 💡 排序依据：

                - 如果是网盘：0:文件名 1:文件大小 2:创建时间 3:修改时间 4:文件类型
                - 如果是回收站：10:文件名 11:保留时间 12:删除时间 13:文件大小 14:文件类型

            - sortType: 0 | 1 = <default> 💡 排序顺序：0:升序 1:降序
            - resType: 0 | 1 = <default> 💡 不为 0，则会排除目录
            - dirType: int = <default> 💡 目录类型: 1:分享 4:回收站
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_file_page_data"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        payload = {"page": 0, "pageSize": 100, "fileTypes": [1,2,3,4,5,6,7,8,9,10,11], **payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_info_by_file_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_info_by_file_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_info_by_file_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """用 "fileId" 来查询对应的文件或目录的信息

        POST https://api.guangyapan.com/userres/v1/file/get_info_by_file_id

        :payload:
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_info_by_file_id"
        if isinstance(payload, str):
            payload = {"fileId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_info_by_task_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_info_by_task_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_info_by_task_id(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """用 "taskId" 来查询对应的文件或目录的信息

        POST https://api.guangyapan.com/userres/v1/file/get_info_by_task_id

        :payload:
            - taskId: str
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_info_by_task_id"
        if isinstance(payload, str):
            payload = {"taskId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_list(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_list(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_list(
        self, 
        payload: str | dict = "", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """罗列目录

        POST https://api.guangyapan.com/userres/v1/file/get_file_list

        :payload:
            - parentId: str = ""  💡 父目录 id，是根目录则不用传，可以为 "*"（全部）
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小，最大值 1000
            - fileTypes: list[int] = <default> 💡 筛选文件类型：1:图片 2:视频 3:音频 4:文档 5:压缩包 8:安装包 9:BT种子 6,7,10,11:其它
            - orderBy: int = <default> 💡 排序依据：

                - 如果是网盘：0:文件名 1:文件大小 2:创建时间 3:修改时间 4:文件类型
                - 如果是回收站：10:文件名 11:保留时间 12:删除时间 13:文件大小 14:文件类型

            - sortType: 0 | 1 = <default> 💡 排序顺序：0:升序 1:降序
            - resType: 0 | 1 = <default> 💡 不为 0，则会排除目录
            - dirType: int = <default> 💡 目录类型: 4:回收站
            - needSubFolderStat: bool = <default>
            - needPlayRecord: bool = <default>
        """
        api = "https://api.guangyapan.com/userres/v1/file/get_file_list"
        if isinstance(payload, str):
            payload = {"parentId": payload}
        payload = {"page": 0, "pageSize": 100, **payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_mkdir(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_mkdir(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_mkdir(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """创建目录

        POST https://api.guangyapan.com/userres/v1/file/create_dir

        :payload:
            - dirName: str
            - parentId: str = ""           💡 父目录 id，是根目录则不用传
            - failIfNameExist: bool = True 💡 如果为 True，则当目录已存在时失败，否则自动在名字后面加上类似 "(1)" 的序号后缀再创建
        """
        api = "https://api.guangyapan.com/userres/v1/file/create_dir"
        if isinstance(payload, str):
            payload = {"dirName": payload}
        payload.setdefault("failIfNameExist", True)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_move(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_move(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_move(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """移动文件或目录

        POST https://api.guangyapan.com/userres/v1/file/move_file

        .. note::
            任务会提交到后台执行

        :payload:
            - fileIds: list[str]
            - parentId: str = ""
        """
        api = "https://api.guangyapan.com/userres/v1/file/move_file"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_recycle(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_recycle(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_recycle(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """从回收站还原文件或目录

        POST https://api.guangyapan.com/userres/v1/file/recycle_file

        .. note::
            任务会提交到后台执行

        :payload:
            - fileIds: list[str]
        """
        api = "https://api.guangyapan.com/userres/v1/file/recycle_file"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_rename(
        self, 
        payload: tuple[str, str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_rename(
        self, 
        payload: tuple[str, str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_rename(
        self, 
        payload: tuple[str, str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """重命名文件或目录

        POST https://api.guangyapan.com/userres/v1/file/rename

        :payload:
            - fileId: str
            - newName: str
        """
        api = "https://api.guangyapan.com/userres/v1/file/rename"
        if not isinstance(payload, dict):
            fid, name = payload
            payload = {"fileId": fid, "newName": name}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_report_play_record(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_report_play_record(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_report_play_record(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """更新视频的播放进度

        POST https://api.guangyapan.com/userres/v1/report_play_record

        :payload:
            - fileId: str
            - duration: int
            - milliSeconds: int
        """
        api = "https://api.guangyapan.com/userres/v1/report_play_record"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_restore_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_restore_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_restore_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """罗列最近转存

        POST https://api.guangyapan.com/userres/v1/get_restore_list

        :payload:
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
            - orderBy: int = <default> 💡 排序依据：0:文件名 1:文件大小 2:创建时间 3:修改时间 4:文件类型
            - sortType: 0 | 1 = <default> 💡 排序顺序：0:升序 1:降序
            - cursor: int | str = <default>
        """
        api = "https://api.guangyapan.com/userres/v1/get_restore_list"
        if isinstance(payload, int):
            payload = {"page": payload}
        payload.setdefault("pageSize", payload)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_search(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_search(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_search(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """搜索

        POST https://api.guangyapan.com/userres/v1/file/search_files

        .. caution::
            似乎只支持从根目录搜索

        :payload:
            - name: str           💡 查询关键词
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
        """
        api = "https://api.guangyapan.com/userres/v1/file/search_files"
        if isinstance(payload, str):
            payload = {"name": payload}
        payload.setdefault("pageSize", 100)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_user_action_delete(
        self, 
        payload: str | Iterable[str] | dict = "", 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_user_action_delete(
        self, 
        payload: str | Iterable[str] | dict = "", 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_user_action_delete(
        self, 
        payload: str | Iterable[str] | dict = "", 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """删除最近查看

        POST https://api.guangyapan.com/userres/v1/delete_user_action

        :payload:
            - {"actionCollections": list[{"collectionId": str}]]}
        """
        api = "https://api.guangyapan.com/userres/v1/delete_user_action"
        if isinstance(payload, str):
            payload = {"actionCollections": [{"collectionId": payload}]}
        elif not isinstance(payload, dict):
            payload = {"actionCollections": [{"collectionId": id} for id in payload]}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_user_action_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_user_action_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_user_action_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """罗列最近查看

        POST https://api.guangyapan.com/userres/v1/get_user_action

        :payload:
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
            - cursor: int | str = <default>
            - fileTypes: list[int] = <default> 💡 筛选文件类型：1:图片 2:视频 3:音频 4:文档 5:压缩包 8:安装包 9:BT种子 6,7,10,11:其它
            - excludeFileTypes: list[int] = <default> 💡 过滤文件类型，说明同上
        """
        api = "https://api.guangyapan.com/userres/v1/get_user_action"
        if isinstance(payload, int):
            payload = {"page": payload}
        payload.setdefault("pageSize", payload)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_access_token(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_access_token(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_access_token(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取分享链接的访问令牌

        POST https://api.guangyapan.com/userres/v1/get_share_access_token

        :payload:
            - shareId: str
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_access_token"
        if isinstance(payload, str):
            payload = {"shareId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_create(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_create(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_create(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """创建分享

        POST https://api.guangyapan.com/userres/v1/share_file

        :payload:
            - fileIds: list[str]
            - title: str = ""
            - shareType: 0 | 1| 2 = 0   💡 提取码：0:无 1:随机生成 2:自定义 
            - validateDuration: int = 0 💡 有效时间（单位：秒），0 为永久有效
            - autoFillCode: bool = True 💡 是否自动填充提取码
            - code: str = ""            💡 提取密码
            - downloadType: int = 1     💡 下载类型
            - trafficLimit: int = 0     💡 免登录下载流量限制，0 为不限
            - maxRestoreCount: int = 0  💡 最大转存次数，0 为不限
        """
        api = "https://api.guangyapan.com/userres/v1/share_file"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """取消分享

        POST https://api.guangyapan.com/userres/v1/delete_share

        :payload:
            - ids: list[str]
        """
        api = "https://api.guangyapan.com/userres/v1/delete_share"
        if isinstance(payload, str):
            payload = {"ids": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"ids": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_delete_invalid(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_delete_invalid(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_delete_invalid(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """清理全部失效链接

        POST https://api.guangyapan.com/userres/v1/delete_invalid_share
        """
        api = "https://api.guangyapan.com/userres/v1/delete_invalid_share"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def share_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_list(
        self, 
        payload: int | dict = 0, 
        /, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """自己的分享列表

        POST https://api.guangyapan.com/userres/v1/get_share_list

        :payload:
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
            - orderType: int = <default> 💡 排序依据：1:分享时间 2:文件名 3:流量状态 4:文件状态
            - sortType: 0 | 1 = <default> 💡 排序顺序：0:升序 1:降序
            - status: 0 | 1 | 2 = 0 💡 状态：0:全部 1:有效 2:已过期 3:已失效
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_list"
        if isinstance(payload, int):
            payload = {"page": payload}
        payload.setdefault("pageSize", 100)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_download_url(
        self, 
        file_id: str, 
        /, 
        access_token: str, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> str:
        ...
    @overload
    def share_download_url(
        self, 
        file_id: str, 
        /, 
        access_token: str, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, str]:
        ...
    def share_download_url(
        self, 
        file_id: str, 
        /, 
        access_token: str, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> str | Coroutine[Any, Any, str]:
        """获取下载链接

        :param file_id: 文件 id
        :param access_token: 访问令牌
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 下载链接
        """
        def gen_step():
            resp = yield self.download_url_info(
                {"accessToken": access_token, "fileId": file_id}, 
                async_=async_, 
                **request_kwargs, 
            )
            check_response(resp)
            return resp["data"]["downloadUrl"]
        return run_gen_step(gen_step, async_)

    @overload
    def share_download_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_download_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_download_url_info(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取下载链接

        POST https://api.guangyapan.com/userres/v1/get_share_download_url

        :payload:
            - accessToken: str
            - fileId: str
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_download_url"
        payload.setdefault("download", True)
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def share_get_files_size(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_get_files_size(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_get_files_size(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取一批的文件大小

        POST https://api.guangyapan.com/userres/v1/get_share_files_size

        :payload:
            - accessToken: str
            - fileIds: list[str]
            - download: bool = <default>
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_files_size"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def share_list_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_list_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_list_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """自己的分享列表

        POST https://api.guangyapan.com/userres/v1/get_share_page_files_list

        :payload:
            - accessToken: str
            - parent_id: str = ""
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
            - orderType: int = <default> 💡 排序依据：0:文件名 1:文件大小 2:创建时间 3:修改时间 4:文件类型
            - sortType: 0 | 1 = <default> 💡 排序顺序：0:升序 1:降序
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_page_files_list"
        payload.setdefault("pageSize", 100)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_restore(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_restore(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_restore(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """转存分享

        POST https://api.guangyapan.com/userres/v1/restore_share

        :payload:
            - accessToken: str
            - fileIds: list[str] 💡 分享链接里的文件或目录的 id
            - parentId: str = "" 💡 你的网盘中的目录 id
        """
        api = "https://api.guangyapan.com/userres/v1/restore_share"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_search_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_search_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_search_files(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """转存分享

        POST https://api.guangyapan.com/userres/v1/share_page_search_files

        :payload:
            - accessToken: str
            - keyword: str        💡 查询关键词
            - page: int = 0       💡 页号，从 0 开始
            - pageSize: int = 100 💡 分页大小
        """
        api = "https://api.guangyapan.com/userres/v1/share_page_search_files"
        payload.setdefault("pageSize", 100)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_summary(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_summary(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_summary(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """分享概要信息

        POST https://api.guangyapan.com/userres/v1/get_share_summary

        :payload:
            - shareId: str
        """
        api = "https://api.guangyapan.com/userres/v1/get_share_summary"
        if isinstance(payload, str):
            payload = {"shareId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_template(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_template(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_template(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取分享文案模版

        POST https://api.guangyapan.com/misc/v1/get_share_template
        """
        api = "https://api.guangyapan.com/misc/v1/get_share_template"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def share_template_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_template_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_template_set(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """更新分享文案模版

        POST https://api.guangyapan.com/misc/v1/get_share_template

        .. note::
            占位符用 '{{' 和 '}}' 包起来，有一些字段可用：filename、link

        :payload:
            - shareTemplate: str
        """
        api = "https://api.guangyapan.com/misc/v1/get_share_template"
        if isinstance(payload, str):
            payload = {"shareTemplate": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def share_update(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def share_update(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def share_update(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """更新分享

        POST https://api.guangyapan.com/userres/v1/update_share

        :payload:
            - id: str                           💡 分享 id
            - title: str = <default>            💡 分享标题
            - shareType: 0 | 1| 2 = <default>   💡 提取码：0:无 1:随机生成 2:自定义 
            - validateDuration: int = <default> 💡 有效时间（单位：秒），0 为永久有效
            - autoFillCode: bool = <default>    💡 是否自动填充提取码
            - code: str = <default>             💡 提取密码
            - downloadType: int = <default>     💡 下载类型
            - trafficLimit: int = <default>     💡 免登录下载流量限制，0 为不限
            - maxRestoreCount: int = <default>  💡 最大转存次数，0 为不限
        """
        api = "https://api.guangyapan.com/userres/v1/update_share"
        if isinstance(payload, str):
            payload = {"fileIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (list, tuple)):
                payload = tuple(payload)
            payload = {"fileIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def fs_task_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def fs_task_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def fs_task_status(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取后台任务进度（复制、移动、删除、还原、清空回收站、转存分享、解压 等）

        POST https://api.guangyapan.com/userres/v1/get_task_status

        :payload:
            - taskId: str
        """
        api = "https://api.guangyapan.com/userres/v1/get_task_status"
        if isinstance(payload, str):
            payload = {"taskId": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def upload_check_can_flash_upload(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_check_can_flash_upload(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_check_can_flash_upload(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """检查是否可以秒传

        POST https://api.guangyapan.com/userres/v1/check_can_flash_upload

        .. note::
            ``pyload`` 相关数据取自 ``GuangyaPanClient.upload_res_center_token`` 接口响应

        :payload:
            - taskId: str
            - gcid: str
        """
        api = "https://api.guangyapan.com/userres/v1/check_can_flash_upload"
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def upload_query_uploading_tasks_stat(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_query_uploading_tasks_stat(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_query_uploading_tasks_stat(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取正在上传任务的统计信息

        POST https://api.guangyapan.com/userres/v1/query_uploading_tasks_stat
        """
        api = "https://api.guangyapan.com/userres/v1/query_uploading_tasks_stat"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def upload_res_center_token(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_res_center_token(
        self, 
        payload: dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_res_center_token(
        self, 
        payload: dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """尝试秒传

        POST https://api.guangyapan.com/userres/v1/get_res_center_token

        .. caution::
            如果文件名已经存在，则会自动在名字后面加上类似 "(1)" 的序号后缀再创建

        .. todo::
            我看浏览器上，很多时候压根没传 md5，最后也能秒传成功，这里面的机制还有待清晰

        :payload:
            - res: {fileSize: int, md5: str} 💡 文件信息，需要 md5 和 文件大小
            - name: str 💡 文件名
            - parentId: int = ""
            - capacity: int = 2
        """
        api = "https://api.guangyapan.com/userres/v1/get_res_center_token"
        payload.setdefault("capacity", 2)
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def upload_task_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_task_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_task_delete(
        self, 
        payload: str | Iterable[str] | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """删除上传任务

        POST https://api.guangyapan.com/userres/v1/file/delete_upload_task

        :payload:
            - taskIds: list[str]
        """
        api = "https://api.guangyapan.com/userres/v1/file/delete_upload_task"
        if isinstance(payload, str):
            payload = {"taskIds": [payload]}
        elif not isinstance(payload, dict):
            if not isinstance(payload, (tuple, list)):
                payload = tuple(payload)
            payload = {"taskIds": payload}
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def upload_file_fast(
        self, 
        /, 
        file_md5: str, 
        file_size: int, 
        file_name: str = "", 
        parent_id: str = "", 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_file_fast(
        self, 
        /, 
        file_md5: str, 
        file_size: int, 
        file_name: str = "", 
        parent_id: str = "", 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_file_fast(
        self, 
        /, 
        file_md5: str, 
        file_size: int, 
        file_name: str = "", 
        parent_id: str = "", 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """尝试秒传文件

        :param file_md5: 文件的 MD5 散列值
        :param file_size: 文件大小
        :param file_name: 文件名，不传则用随机产生 uuid4
        :param parent_id: 要上传的目标目录
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应，里面会添加一个 "reuse" 字段，如果值为 True，则意味着秒传成功，否则失败
        """
        if not file_name:
            file_name = str(uuid4())
        def gen_step():
            resp = yield self.upload_res_center_token(
                {
                    "res": {"fileSize": file_size, "md5": file_md5}, 
                    "name": file_name, 
                    "parentId": parent_id, 
                }, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp.get("code") == 156:
                resp["reuse"] = True
            elif resp.get("msg") != "success":
                resp["reuse"] = False
            else:
                upload_data = resp["data"]
                task_id = upload_data["taskId"]
                resp2 = yield self.upload_check_can_flash_upload(
                    {"taskId": task_id, "gcid": upload_data["gcid"]}, 
                    async_=async_, 
                    **request_kwargs, 
                )
                resp["reuse"] = bool(resp2.get("data", {}).get("canFlashUpload"))
            return resp
        return run_gen_step(gen_step, async_)

    @overload
    def upload_file(
        self, 
        /, 
        file: ( str | PathLike | URL | SupportsGeturl | 
                Buffer | SupportsRead[Buffer] | Iterable[Buffer] ), 
        file_name: str = "", 
        file_md5: str = "", 
        file_size: int = -1, 
        parent_id: str = "", 
        slice_size: int = 0, 
        *, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def upload_file(
        self, 
        /, 
        file: ( str | PathLike | URL | SupportsGeturl | 
                Buffer | SupportsRead[Buffer] | Iterable[Buffer] | AsyncIterable[Buffer] ), 
        file_name: str = "", 
        file_md5: str = "", 
        file_size: int = -1, 
        parent_id: str = "", 
        slice_size: int = 0, 
        *, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def upload_file(
        self, 
        /, 
        file: ( str | PathLike | URL | SupportsGeturl | 
                Buffer | SupportsRead[Buffer] | Iterable[Buffer] | AsyncIterable[Buffer] ), 
        file_name: str = "", 
        file_md5: str = "", 
        file_size: int = -1, 
        parent_id: str = "", 
        slice_size: int = 0, 
        *, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """上传文件

        :param file: 待上传的文件

            - 如果为 ``collections.abc.Buffer``，则作为二进制数据上传
            - 如果为 ``filewrap.SupportsRead``，则作为可读的二进制文件上传
            - 如果为 ``str`` 或 ``os.PathLike``，则视为路径，打开后作为文件上传
            - 如果为 ``yarl.URL`` 或 ``http_request.SupportsGeturl`` (``pip install python-http_request``)，则视为超链接，打开后作为文件上传
            - 如果为 ``collections.abc.Iterable[collections.abc.Buffer]`` 或 ``collections.abc.AsyncIterable[collections.abc.Buffer]``，则迭代以获取二进制数据，逐步上传

        :param file_name: 文件名
        :param file_md5: 文件的 MD5 散列值
        :param file_size: 文件大小
        :param parent_id: 要上传的目标目录
        :param slice_size: 分块大小，断点续传时，如果只上传过少于 2 个分块时，会被使用
        :param async_: 是否异步
        :param request_kwargs: 其它请求参数

        :return: 接口响应
        """
        def gen_step():
            nonlocal file, file_md5, file_name, file_size, slice_size
            def do_upload(file):
                return self.upload_file(
                    file=file, 
                    file_name=file_name, 
                    file_md5=file_md5, 
                    file_size=file_size, 
                    parent_id=parent_id, 
                    slice_size=slice_size, 
                    async_=async_, 
                    **request_kwargs, 
                )
            try:
                file = getattr(file, "getbuffer")()
            except (AttributeError, TypeError):
                pass
            if isinstance(file, Buffer):
                file = memoryview(file).cast("B")
                file_size = file.nbytes
                if not file_md5:
                    file_md5 = md5(file).hexdigest()
            elif isinstance(file, (str, PathLike)):
                path = fsdecode(file)
                if not file_name:
                    file_name = basename(path)
                return do_upload(open(path, "rb"))
            elif isinstance(file, SupportsRead):
                seek = getattr(file, "seek", None)
                seekable = False
                curpos = 0
                if callable(seek):
                    if async_:
                        seek = ensure_async(seek, threaded=True)
                    try:
                        seekable = getattr(file, "seekable")()
                    except (AttributeError, TypeError):
                        try:
                            curpos = yield seek(0, 1)
                            seekable = True
                        except Exception:
                            seekable = False
                if not file_md5:
                    if not seekable:
                        fsrc = file
                        file = TemporaryFile()
                        if async_:
                            yield copyfileobj_async(fsrc, file)
                        else:
                            copyfileobj(fsrc, file)
                        file.seek(0)
                        return do_upload(file)
                    try:
                        if async_:
                            file_size, hashobj = yield file_digest_async(file)
                        else:
                            file_size, hashobj = file_digest(file)
                    finally:
                        yield cast(Callable, seek)(curpos)
                    file_md5 = hashobj.hexdigest()
                if file_size < 0:
                    try:
                        fileno = getattr(file, "fileno")()
                        file_size = fstat(fileno).st_size - curpos
                    except (AttributeError, TypeError, OSError):
                        try:
                            file_size = len(file) - curpos # type: ignore
                        except TypeError:
                            if seekable:
                                try:
                                    file_size = (yield cast(Callable, seek)(0, 2)) - curpos
                                finally:
                                    yield cast(Callable, seek)(curpos)
            elif isinstance(file, (URL, SupportsGeturl)):
                if isinstance(file, URL):
                    url = str(file)
                else:
                    url = file.geturl()
                if async_:
                    from httpfile import AsyncHTTPFileReader
                    async def request():
                        file: AsyncHTTPFileReader = await AsyncHTTPFileReader.new(url)
                        async with file:
                            return await do_upload(file)
                    return request()
                else:
                    from httpfile import HTTPFileReader
                    with HTTPFileReader(url) as file:
                        return do_upload(file)
            elif not file_md5 or file_size < 0:
                if async_:
                    file = bytes_iter_to_async_reader(file) # type: ignore
                else:
                    file = bytes_iter_to_reader(file) # type: ignore
                return do_upload(file)
            if not file_name:
                file_name = getattr(file, "name", "")
                file_name = basename(file_name)
            if not file_name:
                file_name = str(uuid4())
            if file_size < 0:
                file_size = getattr(file, "length", 0)
            resp = yield self.upload_file_fast(
                file_md5, 
                file_size, 
                file_name, 
                parent_id, 
                async_=async_, 
                **request_kwargs, 
            )
            if resp["reuse"]:
                return resp
            from .upload import upload_file
            upload_data = resp["data"]
            yield upload_file(
                token=upload_data["creds"], 
                url=upload_data["fullEndPoint"] + "/" + upload_data["objectPath"], 
                file=file, # type: ignore
                filesize=file_size, 
                partsize=slice_size, 
                async_=async_, # type: ignore
                **request_kwargs, 
            )
            return resp
        return run_gen_step(gen_step, async_)

    @overload
    def user_assets(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def user_assets(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def user_assets(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取个人资产：vip状态、剩余空间 等

        POST https://api.guangyapan.com/assets/v1/get_assets
        """
        api = "https://api.guangyapan.com/assets/v1/get_assets"
        return self.request(api, async_=async_, **request_kwargs)

    @overload
    def user_authorize(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def user_authorize(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def user_authorize(
        self, 
        payload: str | dict, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """扫码授权登录

        POST https://account.guangyapan.com/v1/user/device/authorize

        :payload:
            - user_code: str 💡 二维码的 code
            - client_id: str = "aMe-8VSlkrbQXpUR"
            - scope: str = "user profile sso offline"
            - state: str = "ACCOMPLISHED" 💡 扫码后状态

                - "WAITING_CONSENT": 等待同意
                - "ACCESS_DENIED":   取消登录
                - "ACCOMPLISHED":    同意登录
        """
        api = "https://account.guangyapan.com/v1/user/device/authorize"
        if isinstance(payload, str):
            payload = {"user_code": payload}
        payload = {
            "client_id": "aMe-8VSlkrbQXpUR", 
            "scope": "user profile sso offline", 
            "state": "ACCOMPLISHED", 
            **payload, 
        }
        return self.request(api, payload, async_=async_, **request_kwargs)

    @overload
    def user_me(
        self, 
        /, 
        async_: Literal[False] = False, 
        **request_kwargs, 
    ) -> dict:
        ...
    @overload
    def user_me(
        self, 
        /, 
        async_: Literal[True], 
        **request_kwargs, 
    ) -> Coroutine[Any, Any, dict]:
        ...
    def user_me(
        self, 
        /, 
        async_: Literal[False, True] = False, 
        **request_kwargs, 
    ) -> dict | Coroutine[Any, Any, dict]:
        """获取个人信息

        GET https://account.guangyapan.com/v1/user/me
        """
        api = "https://account.guangyapan.com/v1/user/me"
        return self.request(api, method="GET", async_=async_, **request_kwargs)

# TODO: 浏览器上抓包，搜索 /userres/，会得到大量接口，可以尝试逐个分析一下
# TODO: 如同上面，更换多种中间路径，搜索一下相关的接口，逐个分析一下
