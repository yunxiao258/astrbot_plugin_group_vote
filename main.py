"""AstrBot 群投票、活动报名与公平抽奖插件（astrbot_plugin_group_vote）。"""

from __future__ import annotations

import asyncio
import os
import re
import secrets
import time
from datetime import datetime
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.all import MessageChain
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Plain
from astrbot.api.star import Context, Star, StarTools

try:
    from .hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
    from .storage import VoteStorage
except ImportError:
    from hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
    from storage import VoteStorage

PLUGIN_NAME = "astrbot_plugin_group_vote"
PLUGIN_AUTHOR = "云晓"
PLUGIN_DESC = (
    "群聊投票（单选/多选/匿名/进度条）、活动报名（上限与候补递补）与公平随机抽奖"
)
PLUGIN_VERSION = "1.0.3"
PLUGIN_REPO = "https://github.com/yunxiao258/astrbot_plugin_group_vote"

_VOTE_CMD_RE = re.compile(
    r"^[\\/／]?\s*(?:投票|vote)\b\s*(.*)$", re.IGNORECASE | re.DOTALL
)
_SIGNUP_CMD_RE = re.compile(
    r"^[\\/／]?\s*(?:报名|活动报名)\b\s*(.*)$", re.IGNORECASE | re.DOTALL
)
_LOTTERY_CMD_RE = re.compile(
    r"^[\\/／]?\s*(?:抽奖|公平抽奖)\b\s*(.*)$", re.IGNORECASE | re.DOTALL
)
_DURATION_FLAG_RE = re.compile(
    r"--(?:限时|期限|time)\s*=\s*(\d+)\s*([smhdSMHD分钟小时天]?)", re.IGNORECASE
)
_MULTI_FLAG_RE = re.compile(r"--(?:多选|multi)\s*=\s*(\d+)", re.IGNORECASE)
_ANON_FLAG_RE = re.compile(r"--(?:匿名|anon)\b", re.IGNORECASE)


def parse_duration_seconds(raw_num: str, unit: str) -> int:
    try:
        n = int(raw_num)
    except (TypeError, ValueError):
        return 0
    if n <= 0:
        return 0
    u = (unit or "m").strip().lower()
    if u in ("s", "秒"):
        return min(n, 86400 * 30)
    if u in ("h", "小时"):
        return min(n * 3600, 86400 * 30)
    if u in ("d", "天"):
        return min(n * 86400, 86400 * 30)
    return min(n * 60, 86400 * 30)


def extract_group_id(umo: str, event: Any = None) -> str:
    if event is not None and callable(getattr(event, "get_group_id", None)):
        try:
            gid = str(event.get_group_id() or "").strip()
            if gid:
                return gid
        except Exception:
            pass
    s = str(umo or "")
    if ":GroupMessage:" in s:
        return s.rsplit(":", 1)[-1]
    return ""


def render_bar(ratio: float, width: int = 12) -> str:
    filled = max(0, min(width, round(ratio * width)))
    return "█" * filled + "░" * (width - filled)


def fmt_deadline(ts: float) -> str:
    if not ts or ts <= 0:
        return "不限时"
    return datetime.fromtimestamp(ts).strftime("%m-%d %H:%M")


class GroupVotePlugin(Star):
    """群投票、活动报名与公平抽奖插件（可独立运行，亦原生接入生态中枢）。"""

    HUB_PROTOCOL_VERSION = HUB_PROTOCOL_VERSION

    def __init__(
        self,
        context: Context,
        config: AstrBotConfig | None = None,
        data_dir: str | None = None,
    ) -> None:
        super().__init__(context)
        self.config: dict[str, Any] = config if isinstance(config, dict) else {}
        if data_dir:
            self.data_dir = os.path.abspath(data_dir)
        else:
            try:
                self.data_dir = os.path.abspath(
                    str(StarTools.get_data_dir(PLUGIN_NAME))
                )
            except Exception:
                base_data = os.path.dirname(
                    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                )
                self.data_dir = os.path.join(
                    os.path.abspath(base_data), "plugin_data", PLUGIN_NAME
                )
        self.store = VoteStorage(self.data_dir)
        self._bg_task: asyncio.Task | None = None
        self._running = False
        logger.info(f"【{PLUGIN_NAME}】插件初始化完成，数据目录: {self.data_dir}")

    # ==================== 配置安全读取 ====================

    def _cfg_int(self, key: str, default: int, min_val: int = 0) -> int:
        raw = self.config.get(key, default)
        if raw is None or isinstance(raw, bool):
            return max(min_val, default)
        try:
            return max(min_val, int(raw))
        except (TypeError, ValueError):
            return max(min_val, default)

    def _cfg_bool(self, key: str, default: bool) -> bool:
        val = self.config.get(key, default)
        if isinstance(val, bool):
            return val
        if isinstance(val, (int, float)):
            return bool(val)
        s = str(val or "").strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off", ""):
            return False
        return default

    def _extra_admins(self) -> set[str]:
        raw = str(self.config.get("admin_user_ids", "") or "")
        return {x.strip() for x in raw.split(",") if x.strip()}

    def _is_admin(self, event: AstrMessageEvent) -> bool:
        try:
            if bool(event.is_admin()):
                return True
        except Exception:
            pass
        uid = str(event.get_sender_id() or "").strip()
        return uid in self._extra_admins()

    def _can_manage(self, event: AstrMessageEvent, creator_id: str) -> bool:
        if self._is_admin(event):
            return True
        return str(event.get_sender_id() or "").strip() == str(creator_id)

    @staticmethod
    def _reply(event: AstrMessageEvent, text: str):
        return event.chain_result([Plain(text)])

    # ==================== 生命周期与自动截止调度 ====================

    async def initialize(self) -> None:
        if self._bg_task is not None and not self._bg_task.done():
            return
        self._running = True
        self._bg_task = asyncio.create_task(self._deadline_loop())

    async def terminate(self) -> None:
        self._running = False
        if self._bg_task is not None:
            self._bg_task.cancel()
            try:
                await self._bg_task
            except asyncio.CancelledError:
                pass
            self._bg_task = None
        self.store.save_all(do_fsync=True)

    async def _deadline_loop(self) -> None:
        while self._running:
            interval = self._cfg_int("auto_close_check_seconds", 30, min_val=10)
            await asyncio.sleep(interval)
            try:
                await self.check_deadlines_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"【{PLUGIN_NAME}】自动截止巡检异常: {exc}")

    async def check_deadlines_once(self, now_ts: float | None = None) -> int:
        """检查并结单所有到期投票/报名/抽奖，返回结单总数。"""
        expired = self.store.find_expired(now_ts)
        closed_cnt = 0
        for umo, poll in expired["polls"]:
            self.store.close_poll(umo, poll["id"])
            text = "⏰ 投票已到截止时间，自动结单！\n\n" + self._format_poll(poll)
            await self._push(umo, text)
            self._emit_poll_closed(umo, poll)
            closed_cnt += 1
        for umo, sg in expired["signups"]:
            self.store.close_signup(umo, sg["id"])
            text = "⏰ 活动报名已到截止时间，自动结单！\n\n" + self._format_signup(sg)
            await self._push(umo, text)
            closed_cnt += 1
        for umo, lt in expired["lotteries"]:
            self.store.draw_lottery(umo, lt["id"])
            text = "⏰ 抽奖已到截止时间，自动开奖！\n\n" + self._format_lottery_result(
                lt
            )
            await self._push(umo, text)
            self._emit_lottery_drawn(umo, lt)
            closed_cnt += 1
        return closed_cnt

    async def _push(self, umo: str, text: str) -> bool:
        try:
            await self.context.send_message(umo, MessageChain([Plain(text)]))
            return True
        except Exception as exc:
            logger.warning(f"【{PLUGIN_NAME}】主动推送到 {umo} 失败: {exc}")
            return False

    # ==================== 渲染格式化 ====================

    def _poll_tally(self, poll: dict[str, Any]) -> tuple[list[int], int, int]:
        opts = poll.get("options") or []
        counts = [0] * len(opts)
        votes = poll.get("votes") or {}
        total_ballots = 0
        for rec in votes.values():
            for idx in rec.get("choices") or []:
                if 1 <= idx <= len(opts):
                    counts[idx - 1] += 1
                    total_ballots += 1
        return counts, len(votes), total_ballots

    def _format_poll(self, poll: dict[str, Any]) -> str:
        opts = poll.get("options") or []
        counts, voters, total_ballots = self._poll_tally(poll)
        status = "已结束" if poll.get("closed") else "进行中"
        mode_parts = [
            f"最多选{poll.get('max_choices', 1)}项"
            if int(poll.get("max_choices", 1)) > 1
            else "单选"
        ]
        if poll.get("anonymous"):
            mode_parts.append("匿名")
        dl = fmt_deadline(float(poll.get("deadline_ts", 0) or 0))
        lines = [
            f"🗳️ 投票 #{poll['id']}：{poll['title']}（{status}）",
            f"规则：{' / '.join(mode_parts)} ｜ 截止：{dl} ｜ 参与：{voters} 人（共 {total_ballots} 票）",
            "━━━━━━━━━━━━━━━━━━━━━━",
        ]
        denom = max(1, total_ballots)
        for i, opt in enumerate(opts, 1):
            c = counts[i - 1]
            pct = (c / denom * 100.0) if total_ballots > 0 else 0.0
            lines.append(f"{i}. {opt}")
            lines.append(
                f"   {render_bar(c / denom if total_ballots > 0 else 0.0)} {pct:5.1f}%（{c}票）"
            )
        if not poll.get("anonymous") and voters > 0 and voters <= 15:
            voter_map: dict[int, list[str]] = {i: [] for i in range(1, len(opts) + 1)}
            for rec in (poll.get("votes") or {}).values():
                for idx in rec.get("choices") or []:
                    if idx in voter_map:
                        voter_map[idx].append(rec.get("name", "?"))
            detail = [f"#{i}: {', '.join(ns)}" for i, ns in voter_map.items() if ns]
            if detail:
                lines.append("投票明细：" + " ｜ ".join(detail))
        if not poll.get("closed"):
            lines.append(f"💡 发送 /投票 {poll['id']} <序号> 参与投票")
        return "\n".join(lines)

    def _format_signup(self, sg: dict[str, Any]) -> str:
        status = "已截止" if sg.get("closed") else "报名中"
        lim = int(sg.get("limit", 0))
        members = sg.get("members") or []
        waitlist = sg.get("waitlist") or []
        cap_txt = f"{len(members)}/{lim}" if lim > 0 else f"{len(members)}（不限）"
        dl = fmt_deadline(float(sg.get("deadline_ts", 0) or 0))
        lines = [
            f"📋 活动报名 #{sg['id']}：{sg['title']}（{status}）",
            f"人数：{cap_txt} ｜ 候补：{len(waitlist)} 人 ｜ 截止：{dl}",
            "━━━━━━━━━━━━━━━━━━━━━━",
        ]
        if members:
            for i, m in enumerate(members, 1):
                note = f"（{m['note']}）" if m.get("note") else ""
                lines.append(f"{i}. {m['name']}{note}")
        else:
            lines.append("暂无成员报名，快来抢沙发！")
        if waitlist:
            lines.append("── 候补队列 ──")
            for i, w in enumerate(waitlist, 1):
                note = f"（{w['note']}）" if w.get("note") else ""
                lines.append(f"候补{i}. {w['name']}{note}")
        if not sg.get("closed"):
            lines.append(
                f"💡 发送 /报名 参加 {sg['id']} [备注] 报名；/报名 取消 {sg['id']} 取消"
            )
        return "\n".join(lines)

    def _format_lottery_result(self, lt: dict[str, Any]) -> str:
        parts = lt.get("participants") or {}
        winners = lt.get("winners") or []
        lines = [
            f"🎉 抽奖 #{lt['id']}「{lt['prize']}」开奖结果",
            f"参与总人数：{len(parts)} 人 ｜ 计划名额：{lt.get('winner_count', 1)} 人",
            "━━━━━━━━━━━━━━━━━━━━━━",
        ]
        if winners:
            lines.append("🏆 恭喜中奖名单：")
            for i, w in enumerate(winners, 1):
                lines.append(f"  {i}. {w['name']} ({w['user_id']})")
        else:
            lines.append("本次无人参与，抽奖流拍结束。")
        return "\n".join(lines)

    def _emit_poll_closed(
        self, umo: str, poll: dict[str, Any], event: Any = None
    ) -> None:
        counts, voters, total_ballots = self._poll_tally(poll)
        opts = poll.get("options") or []
        top_opt = ""
        if counts and max(counts) > 0:
            top_opt = opts[counts.index(max(counts))]
        summary = (
            f"投票 #{poll['id']}「{poll['title']}」结单：{voters}人参与/{total_ballots}票"
            + (f"，最高票：{top_opt}" if top_opt else "")
        )
        emit_hub_event(
            PLUGIN_NAME,
            "group_vote.closed",
            {
                "umo": umo,
                "group_id": extract_group_id(umo, event),
                "poll_id": poll["id"],
                "title": poll["title"],
                "total_voters": voters,
                "top_option": top_opt,
                "summary": summary,
            },
            self.context,
        )

    def _emit_lottery_drawn(
        self, umo: str, lt: dict[str, Any], event: Any = None
    ) -> None:
        winners = lt.get("winners") or []
        w_names = ", ".join(w.get("name", "") for w in winners) or "无"
        summary = f"抽奖 #{lt['id']}「{lt['prize']}」开奖（{len(lt.get('participants') or {})}人参与），中奖：{w_names}"
        emit_hub_event(
            PLUGIN_NAME,
            "group_vote.lottery_drawn",
            {
                "umo": umo,
                "group_id": extract_group_id(umo, event),
                "lottery_id": lt["id"],
                "prize": lt["prize"],
                "winners": winners,
                "summary": summary,
            },
            self.context,
        )

    # ==================== 投票指令 ====================

    @filter.command("投票", alias={"vote"}, priority=200)
    async def cmd_vote(self, event: AstrMessageEvent):
        """群投票统一入口"""
        raw = str(getattr(event, "message_str", "") or "").strip()
        m = _VOTE_CMD_RE.match(raw)
        rest = (m.group(1) or "").strip() if m else ""
        umo = str(
            getattr(event, "unified_msg_origin", "")
            or getattr(event, "session", "")
            or "default"
        )

        if not rest or rest in ("帮助", "help", "?"):
            return self._reply(
                event,
                f"🗳️ 群投票助手 v{PLUGIN_VERSION}\n"
                "- /投票 发起 <标题> | <选项1> | <选项2> [--多选=N] [--匿名] [--限时=30m]\n"
                "- /投票 [编号] <序号...>：参与投票（仅 1 个进行中投票时可省略编号）\n"
                "- /投票 撤回 [编号]：撤回已投选票\n"
                "- /投票 结果 [编号]：查看进度条结果\n"
                "- /投票 列表：查看本群投票列表\n"
                "- /投票 结束 <编号> / 删除 <编号>：提前结单或删除（发起人/管理员）",
            )

        parts = rest.split(maxsplit=1)
        sub = parts[0].lower()
        tail = parts[1].strip() if len(parts) > 1 else ""

        if sub in ("发起", "创建", "new", "create"):
            if self._cfg_bool("admin_only_create", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员发起投票")
            active_limit = self._cfg_int("max_active_polls_per_session", 5, min_val=1)
            if len(self.store.list_polls(umo, active_only=True)) >= active_limit:
                return self._reply(
                    event,
                    f"当前会话进行中的投票已达上限（{active_limit} 个），请先结束旧投票",
                )
            return self._handle_create_poll(event, umo, tail)

        if sub in ("列表", "list"):
            polls = self.store.list_polls(umo)
            if not polls:
                return self._reply(
                    event,
                    "当前会话暂无投票记录，发送 /投票 发起 标题 | 选项1 | 选项2 创建。",
                )
            lines = ["🗳️ 本会话投票列表（最近 15 条）："]
            for p in reversed(polls[-15:]):
                st = "已结束" if p.get("closed") else "进行中"
                lines.append(
                    f"#{p['id']} [{st}] {p['title']}（{len(p.get('votes') or {})}人已投）"
                )
            return self._reply(event, "\n".join(lines))

        if sub in ("结果", "查看", "show", "status"):
            pid = int(tail) if tail.isdigit() else None
            poll = self.store.get_poll(umo, pid)
            if not poll:
                return self._reply(event, "未找到对应的投票")
            return self._reply(event, self._format_poll(poll))

        if sub in ("撤回", "revoke"):
            pid = int(tail) if tail.isdigit() else None
            poll = self.store.get_poll(umo, pid, active_only=True)
            if not poll:
                return self._reply(event, "未找到进行中的投票")
            if not self._cfg_bool("allow_vote_change", True):
                return self._reply(event, "当前配置不允许撤回选票")
            _, msg = self.store.revoke_vote(umo, poll["id"], str(event.get_sender_id()))
            return self._reply(event, msg)

        if sub in ("结束", "截止", "close"):
            pid = int(tail) if tail.isdigit() else None
            poll = self.store.get_poll(umo, pid, active_only=True)
            if not poll:
                return self._reply(event, "未找到进行中的投票")
            if not self._can_manage(event, poll.get("creator_id", "")):
                return self._reply(event, "仅投票发起人或管理员可结束投票")
            self.store.close_poll(umo, poll["id"])
            self._emit_poll_closed(umo, poll, event)
            return self._reply(
                event, "✅ 投票已手动结单！\n\n" + self._format_poll(poll)
            )

        if sub in ("删除", "del", "delete"):
            if not tail.isdigit():
                return self._reply(event, "用法：/投票 删除 <编号>")
            poll = self.store.get_poll(umo, int(tail))
            if not poll:
                return self._reply(event, f"未找到投票 #{tail}")
            if not self._can_manage(event, poll.get("creator_id", "")):
                return self._reply(event, "仅投票发起人或管理员可删除投票")
            self.store.delete_poll(umo, poll["id"])
            return self._reply(event, f"🗑️ 已删除投票 #{poll['id']}「{poll['title']}」")

        # 投票动作：支持 /投票 投 <ID> <序号...> 或 /投票 <ID> <序号...> 或 /投票 <序号...>
        vote_str = tail if sub in ("投", "cast") else rest
        tokens = [t for t in re.split(r"[\s,，]+", vote_str) if t]
        if not tokens or not all(t.isdigit() for t in tokens):
            return self._reply(event, "参数格式错误。示例：/投票 1 2 或 /投票 帮助")
        nums = [int(t) for t in tokens]
        active_polls = self.store.list_polls(umo, active_only=True)
        if not active_polls:
            return self._reply(event, "当前会话没有进行中的投票")

        # 仅 1 个进行中投票且未显式给 ID 时：如果首个数字不在已有 ID 集合或只有 1 个数字，直接视为选票序号
        active_ids = {int(p["id"]) for p in active_polls}
        if len(nums) >= 2 and nums[0] in active_ids:
            pid = nums[0]
            choices = nums[1:]
        elif len(active_polls) == 1:
            pid = int(active_polls[0]["id"])
            choices = nums
        else:
            return self._reply(
                event,
                "当前有多个进行中的投票，请指定投票编号：/投票 <投票编号> <选项序号>",
            )

        ok, msg, poll = self.store.cast_vote(
            umo,
            pid,
            str(event.get_sender_id()),
            str(event.get_sender_name() or event.get_sender_id()),
            choices,
            allow_change=self._cfg_bool("allow_vote_change", True),
        )
        if not ok or not poll:
            return self._reply(event, f"❌ {msg}")
        saved_choices = (
            (poll.get("votes") or {}).get(str(event.get_sender_id())) or {}
        ).get("choices") or choices
        chosen_names = "、".join(f"{c}.{poll['options'][c - 1]}" for c in saved_choices)
        return self._reply(
            event, f"✅ {msg}（#{pid}：{chosen_names}）\n\n" + self._format_poll(poll)
        )

    def _handle_create_poll(self, event: AstrMessageEvent, umo: str, spec: str):
        max_choices = 1
        m_multi = _MULTI_FLAG_RE.search(spec)
        if m_multi:
            max_choices = max(1, int(m_multi.group(1)))
            spec = _MULTI_FLAG_RE.sub("", spec)
        anonymous = bool(_ANON_FLAG_RE.search(spec))
        if anonymous:
            spec = _ANON_FLAG_RE.sub("", spec)
        duration_sec = 0
        m_dur = _DURATION_FLAG_RE.search(spec)
        if m_dur:
            duration_sec = parse_duration_seconds(m_dur.group(1), m_dur.group(2))
            spec = _DURATION_FLAG_RE.sub("", spec)
        else:
            def_min = self._cfg_int("default_duration_minutes", 0, min_val=0)
            if def_min > 0:
                duration_sec = def_min * 60

        segs = [s.strip() for s in re.split(r"[|｜\n]+", spec) if s.strip()]
        if len(segs) < 3:
            return self._reply(
                event,
                "用法：/投票 发起 标题 | 选项1 | 选项2 [| 选项3 ...] [--多选=2] [--匿名] [--限时=30m]",
            )
        title = segs[0]
        options = segs[1:]
        max_opts = self._cfg_int("max_options_per_poll", 12, min_val=2)
        if len(options) > max_opts:
            return self._reply(event, f"选项过多（最多支持 {max_opts} 个选项）")

        deadline_ts = (time.time() + duration_sec) if duration_sec > 0 else 0.0
        poll = self.store.create_poll(
            umo=umo,
            title=title,
            options=options,
            creator_id=str(event.get_sender_id()),
            creator_name=str(event.get_sender_name() or event.get_sender_id()),
            max_choices=max_choices,
            anonymous=anonymous,
            deadline_ts=deadline_ts,
        )
        emit_hub_event(
            PLUGIN_NAME,
            "group_vote.created",
            {
                "umo": umo,
                "group_id": extract_group_id(umo, event),
                "poll_id": poll["id"],
                "title": poll["title"],
            },
            self.context,
        )
        return self._reply(event, "✅ 投票创建成功！\n\n" + self._format_poll(poll))

    # ==================== 活动报名指令 ====================

    @filter.command("报名", alias={"活动报名"}, priority=200)
    async def cmd_signup(self, event: AstrMessageEvent):
        """群活动报名与候补自动递补"""
        raw = str(getattr(event, "message_str", "") or "").strip()
        m = _SIGNUP_CMD_RE.match(raw)
        rest = (m.group(1) or "").strip() if m else ""
        umo = str(
            getattr(event, "unified_msg_origin", "")
            or getattr(event, "session", "")
            or "default"
        )

        if not rest or rest in ("帮助", "help", "?"):
            return self._reply(
                event,
                f"📋 活动报名助手 v{PLUGIN_VERSION}\n"
                "- /报名 发起 <活动名称> [人数上限] [--限时=2h]\n"
                "- /报名 参加 [编号] [备注]：报名参加（满员自动进入候补队列）\n"
                "- /报名 取消 [编号]：取消报名（正式名额空出时自动递补候补首位）\n"
                "- /报名 名单 [编号] / 列表：查看报名与候补名单\n"
                "- /报名 结束 [编号]：截止活动报名（发起人/管理员）",
            )

        parts = rest.split(maxsplit=1)
        sub = parts[0].lower()
        tail = parts[1].strip() if len(parts) > 1 else ""

        if sub in ("发起", "创建", "new", "create"):
            if self._cfg_bool("admin_only_create", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员发起活动报名")
            act_lim = self._cfg_int("max_active_signups_per_session", 5, min_val=1)
            if len(self.store.list_signups(umo, active_only=True)) >= act_lim:
                return self._reply(
                    event, f"当前会话进行中的活动报名已达上限（{act_lim} 个）"
                )
            duration_sec = 0
            m_dur = _DURATION_FLAG_RE.search(tail)
            if m_dur:
                duration_sec = parse_duration_seconds(m_dur.group(1), m_dur.group(2))
                tail = _DURATION_FLAG_RE.sub("", tail).strip()
            toks = tail.split()
            if not toks:
                return self._reply(
                    event, "用法：/报名 发起 <活动名称> [人数上限] [--限时=2h]"
                )
            limit = self._cfg_int("default_signup_limit", 0, min_val=0)
            if len(toks) >= 2 and toks[-1].isdigit():
                limit = int(toks[-1])
                title = " ".join(toks[:-1])
            else:
                title = " ".join(toks)
            deadline_ts = (time.time() + duration_sec) if duration_sec > 0 else 0.0
            sg = self.store.create_signup(
                umo=umo,
                title=title,
                creator_id=str(event.get_sender_id()),
                creator_name=str(event.get_sender_name() or event.get_sender_id()),
                limit=limit,
                deadline_ts=deadline_ts,
            )
            return self._reply(
                event, "✅ 活动报名已开启！\n\n" + self._format_signup(sg)
            )

        if sub in ("列表", "list"):
            sgs = self.store.list_signups(umo)
            if not sgs:
                return self._reply(event, "当前会话暂无活动报名记录。")
            lines = ["📋 本会话活动报名列表（最近 15 条）："]
            for s in reversed(sgs[-15:]):
                st = "已截止" if s.get("closed") else "报名中"
                lim_s = f"/{s['limit']}" if s.get("limit") else ""
                lines.append(
                    f"#{s['id']} [{st}] {s['title']}（{len(s.get('members') or [])}{lim_s}人，候补{len(s.get('waitlist') or [])}）"
                )
            return self._reply(event, "\n".join(lines))

        if sub in ("名单", "查看", "show"):
            sid = int(tail) if tail.isdigit() else None
            sg = self.store.get_signup(umo, sid)
            if not sg:
                return self._reply(event, "未找到对应的活动报名")
            return self._reply(event, self._format_signup(sg))

        if sub in ("参加", "加入", "join", "+1"):
            toks = tail.split(maxsplit=1) if tail else []
            sid = int(toks[0]) if (toks and toks[0].isdigit()) else None
            note = (
                toks[1].strip()
                if (sid is not None and len(toks) > 1)
                else (tail if sid is None else "")
            )
            sg = self.store.get_signup(umo, sid, active_only=True)
            if not sg:
                return self._reply(event, "当前没有进行中的活动报名")
            ok, msg, waitlisted, sg = self.store.join_signup(
                umo,
                sg["id"],
                str(event.get_sender_id()),
                str(event.get_sender_name() or event.get_sender_id()),
                note,
            )
            if not ok or not sg:
                return self._reply(event, f"ℹ️ {msg}")
            emit_hub_event(
                PLUGIN_NAME,
                "group_vote.signup_joined",
                {
                    "umo": umo,
                    "group_id": extract_group_id(umo, event),
                    "signup_id": sg["id"],
                    "title": sg["title"],
                    "user_id": str(event.get_sender_id()),
                    "nickname": str(event.get_sender_name() or event.get_sender_id()),
                    "waitlisted": waitlisted,
                },
                self.context,
            )
            return self._reply(event, f"✅ {msg}\n\n" + self._format_signup(sg))

        if sub in ("取消", "退出", "leave", "-1"):
            sid = int(tail) if tail.isdigit() else None
            sg = self.store.get_signup(umo, sid, active_only=True)
            if not sg:
                return self._reply(event, "未找到进行中的活动报名")
            ok, msg, _ = self.store.leave_signup(
                umo, sg["id"], str(event.get_sender_id())
            )
            return self._reply(event, ("✅ " if ok else "❌ ") + msg)

        if sub in ("结束", "截止", "close"):
            sid = int(tail) if tail.isdigit() else None
            sg = self.store.get_signup(umo, sid, active_only=True)
            if not sg:
                return self._reply(event, "未找到进行中的活动报名")
            if not self._can_manage(event, sg.get("creator_id", "")):
                return self._reply(event, "仅活动发起人或管理员可截止报名")
            self.store.close_signup(umo, sg["id"])
            return self._reply(
                event, "✅ 活动报名已截止！\n\n" + self._format_signup(sg)
            )

        return self._reply(event, "未识别子指令，请发送 /报名 帮助 查看用法。")

    # ==================== 公平抽奖指令 ====================

    @filter.command("抽奖", alias={"公平抽奖"}, priority=200)
    async def cmd_lottery(self, event: AstrMessageEvent):
        """群公平随机抽奖与快速抽签"""
        raw = str(getattr(event, "message_str", "") or "").strip()
        m = _LOTTERY_CMD_RE.match(raw)
        rest = (m.group(1) or "").strip() if m else ""
        umo = str(
            getattr(event, "unified_msg_origin", "")
            or getattr(event, "session", "")
            or "default"
        )

        if not rest or rest in ("帮助", "help", "?"):
            return self._reply(
                event,
                f"🎁 公平抽奖助手 v{PLUGIN_VERSION}\n"
                "- /抽奖 发起 <奖品> [中奖人数=1] [--限时=10m]\n"
                "- /抽奖 参加 [编号]：报名参加当前抽奖\n"
                "- /抽奖 开奖 [编号]：立即随机开奖（发起人/管理员）\n"
                "- /抽奖 速抽 <人数> <候选1> <候选2> ...：无需报名，直接从候选中公平抽选\n"
                "- /抽奖 列表：查看最近抽奖记录",
            )

        parts = rest.split(maxsplit=1)
        sub = parts[0].lower()
        tail = parts[1].strip() if len(parts) > 1 else ""

        if sub in ("速抽", "快速", "pick"):
            toks = [t for t in re.split(r"[\s,，|｜]+", tail) if t]
            if len(toks) < 3 or not toks[0].isdigit():
                return self._reply(
                    event, "用法：/抽奖 速抽 <抽取人数> <候选1> <候选2> ..."
                )
            k = max(1, int(toks[0]))
            cands = toks[1:]
            picked = secrets.SystemRandom().sample(cands, min(k, len(cands)))
            return self._reply(
                event,
                f"🎲 公平随机抽取结果（{len(picked)}/{len(cands)}）：\n"
                + "\n".join(f"  🏆 {i}. {x}" for i, x in enumerate(picked, 1)),
            )

        if sub in ("发起", "创建", "new", "create"):
            if self._cfg_bool("admin_only_create", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员发起抽奖")
            duration_sec = 0
            m_dur = _DURATION_FLAG_RE.search(tail)
            if m_dur:
                duration_sec = parse_duration_seconds(m_dur.group(1), m_dur.group(2))
                tail = _DURATION_FLAG_RE.sub("", tail).strip()
            toks = tail.split()
            if not toks:
                return self._reply(
                    event, "用法：/抽奖 发起 <奖品名称> [中奖人数=1] [--限时=10m]"
                )
            winner_count = 1
            if len(toks) >= 2 and toks[-1].isdigit():
                winner_count = max(1, int(toks[-1]))
                prize = " ".join(toks[:-1])
            else:
                prize = " ".join(toks)
            dl = (time.time() + duration_sec) if duration_sec > 0 else 0.0
            lt = self.store.create_lottery(
                umo=umo,
                prize=prize,
                creator_id=str(event.get_sender_id()),
                creator_name=str(event.get_sender_name() or event.get_sender_id()),
                winner_count=winner_count,
                deadline_ts=dl,
            )
            return self._reply(
                event,
                f"🎁 抽奖 #{lt['id']} 已发起！\n"
                f"奖品：{lt['prize']} ｜ 名额：{lt['winner_count']} 人 ｜ 截止：{fmt_deadline(dl)}\n"
                f"💡 发送 /抽奖 参加 {lt['id']} 即可参与！",
            )

        if sub in ("参加", "加入", "join"):
            lid = int(tail) if tail.isdigit() else None
            lt = self.store.get_lottery(umo, lid, active_only=True)
            if not lt:
                return self._reply(event, "当前没有进行中的抽奖")
            ok, msg, _ = self.store.join_lottery(
                umo,
                lt["id"],
                str(event.get_sender_id()),
                str(event.get_sender_name() or event.get_sender_id()),
            )
            return self._reply(event, msg if ok else f"ℹ️ {msg}")

        if sub in ("开奖", "draw", "结束"):
            lid = int(tail) if tail.isdigit() else None
            lt = self.store.get_lottery(umo, lid, active_only=True)
            if not lt:
                return self._reply(event, "未找到进行中的抽奖")
            if not self._can_manage(event, lt.get("creator_id", "")):
                return self._reply(event, "仅抽奖发起人或管理员可开奖")
            self.store.draw_lottery(umo, lt["id"])
            self._emit_lottery_drawn(umo, lt, event)
            return self._reply(event, self._format_lottery_result(lt))

        if sub in ("列表", "list"):
            lts = self.store.lotteries.get(umo, [])
            if not lts:
                return self._reply(event, "当前会话暂无抽奖记录。")
            lines = ["🎁 本会话抽奖列表（最近 15 条）："]
            for lt in reversed(lts[-15:]):
                st = "已开奖" if lt.get("closed") else "进行中"
                lines.append(
                    f"#{lt['id']} [{st}] {lt['prize']}（{len(lt.get('participants') or {})}人参与，名额{lt.get('winner_count', 1)}）"
                )
            return self._reply(event, "\n".join(lines))

        return self._reply(event, "未识别子指令，请发送 /抽奖 帮助 查看用法。")

    # ==================== 生态中枢标准接口 ====================

    def hub_status(self) -> dict[str, Any]:
        ov = self.store.stats_overview()
        return {
            "version": PLUGIN_VERSION,
            "status": "online",
            "metrics": {
                "进行中投票": ov["polls_active"],
                "进行中报名": ov["signups_active"],
                "进行中抽奖": ov["lotteries_active"],
                "累计活动": ov["polls_total"]
                + ov["signups_total"]
                + ov["lotteries_total"],
            },
            "actions": ["get_overview", "create_poll", "close_poll", "list_active"],
        }

    async def hub_action(
        self, action: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        p = params or {}
        if action == "get_overview":
            return {"ok": True, "data": self.store.stats_overview()}
        if action == "list_active":
            umo = str(p.get("umo", "")).strip()
            if umo:
                return {
                    "ok": True,
                    "data": {
                        "polls": self.store.list_polls(umo, active_only=True),
                        "signups": self.store.list_signups(umo, active_only=True),
                        "lotteries": [
                            x
                            for x in self.store.lotteries.get(umo, [])
                            if not x.get("closed")
                        ],
                    },
                }
            return {"ok": True, "data": self.store.stats_overview()}
        if action == "create_poll":
            umo = str(p.get("umo", "")).strip()
            title = str(p.get("title", "")).strip()
            options = [
                str(x).strip() for x in (p.get("options") or []) if str(x).strip()
            ]
            if not umo or not title or len(options) < 2:
                return {"ok": False, "error": "缺少 umo / title 或至少 2 个 options"}
            try:
                dur_min = max(0, int(p.get("duration_minutes", 0) or 0))
                max_choices = max(1, int(p.get("max_choices", 1) or 1))
            except (TypeError, ValueError):
                return {
                    "ok": False,
                    "error": "duration_minutes 与 max_choices 必须为整数",
                }
            poll = self.store.create_poll(
                umo=umo,
                title=title,
                options=options,
                creator_id=str(p.get("creator_id", "hub")),
                creator_name=str(p.get("creator_name", "生态中枢")),
                max_choices=max_choices,
                anonymous=bool(p.get("anonymous", False)),
                deadline_ts=(time.time() + dur_min * 60) if dur_min > 0 else 0.0,
            )
            return {
                "ok": True,
                "data": {
                    "id": poll["id"],
                    "title": poll["title"],
                    "options": poll["options"],
                },
            }
        if action == "close_poll":
            umo = str(p.get("umo", "")).strip()
            try:
                pid = int(p.get("poll_id", 0) or 0)
            except (TypeError, ValueError):
                return {"ok": False, "error": "poll_id 必须为整数"}
            if not umo or pid <= 0:
                return {"ok": False, "error": "缺少有效 umo 或 poll_id"}
            poll = self.store.close_poll(umo, pid)
            if not poll:
                return {"ok": False, "error": f"未找到投票 #{pid}"}
            self._emit_poll_closed(umo, poll)
            return {"ok": True, "data": {"id": poll["id"], "closed": True}}
        return {"ok": False, "error": f"不支持的动作：{action}"}
