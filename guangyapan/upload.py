#!/usr/bin/env python3
# encoding: utf-8

__all__ = ["upload_file", "MultipartUploadAbort"]

from collections.abc import AsyncIterable, Buffer, Callable, Coroutine, Iterable
from inspect import isawaitable
from os import fsdecode, PathLike
from typing import cast, overload, Any, Literal

from asynctools import ensure_async
from filewrap import SupportsRead
from http_request import SupportsGeturl
from iterutils import foreach, run_gen_step
from yarl import URL

from .oss import (
    oss_multipart_part_iter, oss_upload, oss_multipart_upload_init, 
    oss_multipart_upload, oss_multipart_upload_complete, 
)


class MultipartUploadAbort(OSError):
    ...


def urlopen(
    url: str, 
    /, 
    bytes_range: str = "", 
    async_: bool = False, 
):
    from urllib3_future_request import request
    headers: dict = {"accept-encoding": "identity"}
    if bytes_range:
        headers["range"] = "bytes=" + bytes_range
    return request(
        url, 
        headers=headers, 
        async_=async_, # type: ignore
    )


def determine_partsize(
    size: int, 
    max_part_count: int = 10 ** 4, 
) -> int:
    """确定分片上传（multipart upload）时的分片大小

    .. note::
        分块大小至少 100 KB

    :param size: 数据大小
    :param min_part_size:  用户期望的分片大小
    :param max_part_count: 最大的分片个数

    :return: 分片大小
    """
    min_part_size = 1024 * 100
    if size <= min_part_size:
        return min_part_size
    n = -(-size // max_part_count)
    partsize = min_part_size
    while partsize < n:
        partsize <<= 1
    return partsize


@overload
def upload_file(
    token: dict, 
    url: str, 
    file: Buffer | str | PathLike | URL | SupportsGeturl | SupportsRead | Iterable[Buffer], 
    filesize: int, 
    partsize: int = 0, 
    upload_id: str = "", 
    reporthook: None | Callable[[int], Any] = None, 
    *, 
    async_: Literal[False] = False, 
    **request_kwargs, 
) -> dict:
    ...
@overload
def upload_file(
    token: dict, 
    url: str, 
    file: Buffer | str | PathLike | URL | SupportsGeturl | SupportsRead | Iterable[Buffer] | AsyncIterable[Buffer], 
    filesize: int, 
    partsize: int = 0, 
    upload_id: str = "", 
    reporthook: None | Callable[[int], Any] = None, 
    *, 
    async_: Literal[True], 
    **request_kwargs, 
) -> Coroutine[Any, Any, dict]:
    ...
def upload_file(
    token: dict, 
    url: str, 
    file: Buffer | str | PathLike | URL | SupportsGeturl | SupportsRead | Iterable[Buffer] | AsyncIterable[Buffer], 
    filesize: int, 
    partsize: int = 0, 
    upload_id: str = "", 
    reporthook: None | Callable[[int], Any] = None, 
    *, 
    async_: Literal[False, True] = False, 
    **request_kwargs, 
) -> dict | Coroutine[Any, Any, dict]:
    """上传文件

    .. note::
        如果想要断点续传，需要提供 ``upload_id``

    :param token: 令牌信息
    :param url: HTTP 请求链接
    :param file: 待上传的文件或其路径
    :param filesize: 文件大小
    :param partsize: 分块大小（如果为 0，则不是分块上传；如果 <0，则自动确定）
    :param upload_id: 上传任务 id
    :param reporthook: 回调函数，可以用来统计已上传的数据量或者展示进度条
    :param async_: 是否异步
    :param request_kwargs: 其它请求参数

    :return: 接口响应
    """
    if upload_id and partsize >= 0:
        partsize = max(partsize, 1024 * 100)
    def gen_step():
        nonlocal file, partsize, upload_id
        parts: list[dict] = []
        skip_size = 0
        try:
            if upload_id:
                yield foreach(
                    parts.append, 
                    oss_multipart_part_iter(
                        token, 
                        url=url, 
                        upload_id=upload_id, 
                        async_=async_, 
                        **request_kwargs, 
                    ), 
                )
                skip_size = sum(p["Size"] for p in parts if p["Size"] >= 1024 * 100)
                if skip_size > filesize:
                    raise OSError(5, "excessive uploads have been detected, please re-upload")
                if parts:
                    last_part_size = parts[-1]["Size"]
                    if last_part_size < 1024 * 100 and skip_size + last_part_size == filesize:
                        skip_size == filesize
                if skip_size and reporthook is not None:
                    ret = reporthook(skip_size)
                    if async_ and isawaitable(ret):
                        yield ret
            else:
                if partsize:
                    if partsize < 0:
                        partsize = determine_partsize(filesize)
                    else:
                        partsize = max(partsize, 1024 * 100)
                else:
                    if isinstance(file, Buffer):
                        pass
                    elif isinstance(file, SupportsRead):
                        seek = getattr(file, "seek")
                        if async_:
                            yield ensure_async(seek, threaded=True)(0)
                        else:
                            seek(0)
                    elif isinstance(file, (str, PathLike, SupportsGeturl, URL)):
                        path = file
                        is_url = False
                        if isinstance(path, str):
                            is_url = path.startswith(("http://", "https://"))
                        elif isinstance(path, (URL, SupportsGeturl)):
                            is_url = True
                            if isinstance(path, URL):
                                path = str(path)
                            else:
                                path = path.geturl()
                        else:
                            path = fsdecode(path)
                        path = cast(str, path)
                        if is_url:
                            if async_:
                                file = yield urlopen(path, async_=True)
                            else:
                                file = urlopen(path)
                        else:
                            file = open(path, "rb")
                    file = cast(Buffer | SupportsRead, file)
                    return oss_upload(
                        token, 
                        url=url, 
                        file=file, 
                        reporthook=reporthook, 
                        async_=async_, 
                        **request_kwargs, 
                    )
            if not upload_id or skip_size < filesize:
                if not upload_id:
                    upload_id = yield oss_multipart_upload_init(
                        token, 
                        url, 
                        async_=async_, 
                        **request_kwargs, 
                    )
                if isinstance(file, SupportsRead):
                    if skip_size:
                        seek = getattr(file, "seek")
                        if async_:
                            yield ensure_async(seek, threaded=True)(skip_size)
                        else:
                            seek(skip_size)
                elif isinstance(file, Buffer):
                    if skip_size:
                        file = memoryview(file).cast("B")[skip_size:]
                elif isinstance(file, (str, PathLike, SupportsGeturl, URL)):
                    path = file
                    is_url = False
                    if isinstance(path, str):
                        is_url = path.startswith(("http://", "https://"))
                    elif isinstance(path, (URL, SupportsGeturl)):
                        is_url = True
                        if isinstance(path, URL):
                            path = str(path)
                        else:
                            path = path.geturl()
                    else:
                        path = fsdecode(path)
                    path = cast(str, path)
                    if is_url:
                        if async_:
                            file = yield urlopen(path, bytes_range=f"{skip_size}-", async_=True)
                        else:
                            file = urlopen(path, bytes_range=f"{skip_size}-")
                    else:
                        file = open(path, "rb")
                        if skip_size:
                            file.seek(skip_size)
                file = cast(Buffer | SupportsRead, file)
                return oss_multipart_upload(
                    token, 
                    url=url, 
                    upload_id=upload_id, 
                    file=file, 
                    partsize=partsize, 
                    parts=parts, 
                    reporthook=reporthook, 
                    async_=async_, 
                    **request_kwargs, 
                )
            else:
                return oss_multipart_upload_complete(
                    token, 
                    url=url, 
                    upload_id=upload_id, 
                    parts=parts, 
                    async_=async_, 
                    **request_kwargs, 
                )
        except BaseException as e:
            data = locals()
            raise MultipartUploadAbort({k: data[k] for k in (
                "filesize", "partsize", "upload_id")}) from e
    return run_gen_step(gen_step, async_)

