"""family_notify：自动发现所有 mobile_app 推送通道并群发。

设计目标：不再在 YAML 里维护收件人名单。
任何人在 HA 里装上 Companion App（注册出 notify.mobile_app_* 服务），
下一次通知就会自动包含他/她。

服务接口：
  family_notify.broadcast(title, message, data?, targets?, exclude?)
    - 每个收件人使用 blocking=True + 有界超时并发发送；
    - sent 只包含真正成功完成调用的服务，failed 记录失败原因；
    - 支持 response，返回 {sent, targets, failed}。
    - “调用被接受”不等于“手机已送达”；本服务不伪造送达确认。
    - 每次有目标的广播完成后触发 ``family_notify_broadcast_completed`` 事件，
      notification_archive 消费该事件，不再逐个拦截 notify 服务调用。
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import voluptuous as vol
from homeassistant.const import EVENT_SERVICE_REGISTERED, EVENT_SERVICE_REMOVED
from homeassistant.core import (
    Event,
    HomeAssistant,
    ServiceCall,
    SupportsResponse,
    callback,
)
from homeassistant.helpers import config_validation as cv
from homeassistant.util import dt as dt_util

DOMAIN = "family_notify"
SERVICE_BROADCAST = "broadcast"
BROADCAST_COMPLETED_EVENT = "family_notify_broadcast_completed"
PREFIX = "mobile_app_"
_LOGGER = logging.getLogger(__name__)
_SEND_TIMEOUT = 20.0

SERVICE_SCHEMA = vol.Schema(
    {
        vol.Optional("title", default="Home Assistant"): cv.string,
        vol.Optional("message", default=""): cv.string,
        vol.Optional("data"): vol.Any(dict, None),
        vol.Optional("targets"): vol.All(cv.ensure_list, [cv.string]),
        vol.Optional("exclude"): vol.All(cv.ensure_list, [cv.string]),
    }
)


def _discover(hass: HomeAssistant) -> list[str]:
    """当前注册的所有 Companion App 推送服务（不含前缀）。"""
    services = hass.services.async_services().get("notify", {})
    return sorted(name for name in services if name.startswith(PREFIX))


def _target_aliases(value: object) -> set[str]:
    """接受 notify.mobile_app_x / mobile_app_x / x 三种写法。"""
    text = str(value).strip()
    if not text:
        return set()
    aliases = {text}
    if text.startswith("notify."):
        text = text[len("notify."):]
        aliases.add(text)
    if text.startswith(PREFIX):
        aliases.add(text[len(PREFIX):])
    return aliases


def _publish(hass: HomeAssistant) -> None:
    targets = _discover(hass)
    names = [t[len(PREFIX):] for t in targets]
    hass.states.async_set(
        "sensor.family_notify_members",
        str(len(targets)),
        {
            "friendly_name": "通知成员",
            "icon": "mdi:account-group",
            "targets": [f"notify.{t}" for t in targets],
            "members": names,
            "updated": dt_util.utcnow().isoformat(),
        },
    )


async def async_setup(hass: HomeAssistant, config: dict[str, Any]) -> bool:
    async def _broadcast(call: ServiceCall) -> dict[str, Any]:
        title = str(call.data.get("title") or "Home Assistant")
        message = str(call.data.get("message") or "")
        extra = call.data.get("data") or {}
        if not isinstance(extra, dict):
            extra = {}
        # 通知中心深链原本由 notification_archive 在全局 notify 拦截层注入。
        # 现在在唯一的通知网关上提供默认值，调用方仍可用 clickAction/url 覆盖。
        if not extra.get("clickAction") and not extra.get("url"):
            extra = {
                **extra,
                "clickAction": "/lovelace/notifications",
                "url": "/lovelace/notifications",
            }

        targets = _discover(hass)
        only = call.data.get("targets")
        if isinstance(only, list) and only:
            wanted: set[str] = set()
            for value in only:
                wanted |= _target_aliases(value)
            targets = [
                t for t in targets if _target_aliases(t) & wanted
            ]
        exclude = call.data.get("exclude") or []
        if isinstance(exclude, list) and exclude:
            dropped: set[str] = set()
            for value in exclude:
                dropped |= _target_aliases(value)
            targets = [
                t for t in targets if not (_target_aliases(t) & dropped)
            ]

        async def _send_one(target: str) -> tuple[str, str | None]:
            """发送给一个收件人；返回 (service, error_or_None)。"""
            payload = {
                "title": title,
                "message": message,
                "data": dict(extra),
            }
            try:
                async with asyncio.timeout(_SEND_TIMEOUT):
                    await hass.services.async_call(
                        "notify", target, payload, blocking=True
                    )
                return target, None
            except TimeoutError:
                return target, f"timeout after {_SEND_TIMEOUT:g}s"
            except Exception as exc:  # noqa: BLE001
                return target, f"{type(exc).__name__}: {exc}"

        results = await asyncio.gather(
            *(_send_one(target) for target in targets)
        )
        sent: list[str] = []
        failed: dict[str, str] = {}
        for target, error in results:
            if error is None:
                sent.append(target)
            else:
                failed[target] = error
                _LOGGER.warning(
                    "family_notify: 推送到 %s 失败：%s", target, error
                )

        # The archive consumes one explicit completion event per broadcast
        # instead of intercepting every per-recipient notify.* service call.
        # Only emit when there was at least one target so a no-op broadcast
        # does not create an archive entry (matching the previous behavior).
        if targets:
            hass.bus.async_fire(
                BROADCAST_COMPLETED_EVENT,
                {
                    "title": title,
                    "message": message,
                    "data": dict(extra),
                    "targets": targets,
                    "sent": sent,
                    "failed": failed,
                },
            )
        _LOGGER.debug(
            "family_notify: 已发送 %d 个，失败 %d 个",
            len(sent),
            len(failed),
        )
        return {
            "sent": len(sent),
            "targets": sent,
            "failed": failed,
        }

    @callback
    def _is_notify_service_event(data: dict[str, Any]) -> bool:
        return data.get("domain") == "notify" and str(
            data.get("service") or ""
        ).startswith(PREFIX)

    @callback
    def _on_notify_service_event(_event: Event) -> None:
        _publish(hass)

    hass.services.async_register(
        DOMAIN,
        SERVICE_BROADCAST,
        _broadcast,
        schema=SERVICE_SCHEMA,
        supports_response=SupportsResponse.OPTIONAL,
    )

    # Refresh membership only when the relevant service set changes.  The old
    # implementation re-published every 5 minutes (288 recorder rows/day).
    hass.bus.async_listen(
        EVENT_SERVICE_REGISTERED,
        _on_notify_service_event,
        event_filter=_is_notify_service_event,
    )
    hass.bus.async_listen(
        EVENT_SERVICE_REMOVED,
        _on_notify_service_event,
        event_filter=_is_notify_service_event,
    )

    _publish(hass)
    hass.bus.async_listen_once(
        "homeassistant_started", lambda _ev: _publish(hass)
    )
    _LOGGER.info("family_notify 就绪：自动发现 mobile_app 推送通道群发")
    return True
