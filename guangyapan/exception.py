#!/usr/bin/env python3
# encoding: utf-8

__all__ = [
    "GuangyaPanError", "GuangyaPanWarning", "GuangyaPanOSError",  
    "GuangyaPanAuthenticationError", "GuangyaPanLoginError", 
]

from collections.abc import Mapping
from functools import cached_property


class GuangyaPanError(Exception):
    """本模块的最基础异常类
    """


class GuangyaPanWarning(GuangyaPanError, UserWarning):
    """本模块的最基础警示类
    """


class GuangyaPanOSError(GuangyaPanError, OSError):
    """本模块的最基础输出输出异常类
    """
    def __getattr__(self, attr, /):
        try:
            return self[attr]
        except KeyError as e:
            raise AttributeError(attr) from e

    def __getitem__(self, key, /):
        message = self.message
        if isinstance(message, Mapping):
            return message[key]
        raise KeyError(key)

    @cached_property
    def message(self, /):
        if args := self.args:
            if len(args) >= 2 and isinstance(args[0], int):
                return args[1]
            return args[0]


class GuangyaPanAuthenticationError(GuangyaPanOSError):
    """当登录状态无效时抛出
    """


class GuangyaPanLoginError(GuangyaPanAuthenticationError):
    """当登录失败时抛出
    """

