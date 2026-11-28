"""投票、活动报名与公平抽奖数据持久化引擎（原子 JSON 写入）。"""

from __future__ import annotations

import json
import os
import secrets
import tempfile
import time
from typing import Any


def atomic_write_json(path: str, data: Any, *, do_fsync: bool = False) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            if do_fsync:
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
        os.replace(tmp, path)
    except Exception:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def safe_read_json(path: str, default: Any) -> Any:
    if not os.path.isfile(path):
        return default
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            data = json.load(f)
        return data if type(data) is type(default) else default
    except Exception:
        return default


class VoteStorage:
    """按会话 UMO 隔离管理投票、报名与抽奖持久化数据。"""

    def __init__(self, data_dir: str) -> None:
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.polls_path = os.path.join(self.data_dir, "polls.json")
        self.signups_path = os.path.join(self.data_dir, "signups.json")
        self.lotteries_path = os.path.join(self.data_dir, "lotteries.json")

        self.polls: dict[str, list[dict[str, Any]]] = safe_read_json(
            self.polls_path, {}
        )
        self.signups: dict[str, list[dict[str, Any]]] = safe_read_json(
            self.signups_path, {}
        )
        self.lotteries: dict[str, list[dict[str, Any]]] = safe_read_json(
            self.lotteries_path, {}
        )

    @staticmethod
    def _next_id(items: list[dict[str, Any]]) -> int:
        mx = 0
        for it in items:
            try:
                mx = max(mx, int(it.get("id", 0)))
            except (TypeError, ValueError):
                continue
        return mx + 1

    def save_polls(self, *, do_fsync: bool = False) -> None:
        atomic_write_json(self.polls_path, self.polls, do_fsync=do_fsync)

    def save_signups(self, *, do_fsync: bool = False) -> None:
        atomic_write_json(self.signups_path, self.signups, do_fsync=do_fsync)

    def save_lotteries(self, *, do_fsync: bool = False) -> None:
        atomic_write_json(self.lotteries_path, self.lotteries, do_fsync=do_fsync)

    def save_all(self, *, do_fsync: bool = True) -> None:
        self.save_polls(do_fsync=do_fsync)
        self.save_signups(do_fsync=do_fsync)
        self.save_lotteries(do_fsync=do_fsync)

    # ==================== 投票 ====================

    def create_poll(
        self,
        umo: str,
        title: str,
        options: list[str],
        creator_id: str,
        creator_name: str,
        max_choices: int = 1,
        anonymous: bool = False,
        deadline_ts: float = 0.0,
    ) -> dict[str, Any]:
        lst = self.polls.setdefault(umo, [])
        item = {
            "id": self._next_id(lst),
            "title": title.strip()[:120],
            "options": [o.strip()[:80] for o in options],
            "max_choices": max(1, min(len(options), int(max_choices))),
            "anonymous": bool(anonymous),
            "creator_id": str(creator_id),
            "creator_name": str(creator_name or creator_id)[:40],
            "created_at": time.time(),
            "deadline_ts": float(deadline_ts or 0.0),
            "closed": False,
            "closed_at": 0.0,
            "votes": {},  # user_id -> {"name": str, "choices": list[int], "ts": float}
        }
        lst.append(item)
        # 保留每个会话最近 80 条记录，优先保留进行中投票
        if len(lst) > 80:
            active = [x for x in lst if not x.get("closed")]
            closed = [x for x in lst if x.get("closed")]
            self.polls[umo] = (
                closed[-(80 - len(active)) :] if len(active) < 80 else []
            ) + active
        self.save_polls()
        return item

    def get_poll(
        self, umo: str, poll_id: int | None = None, *, active_only: bool = False
    ) -> dict[str, Any] | None:
        lst = self.polls.get(umo, [])
        if poll_id is not None:
            for it in lst:
                if int(it.get("id", 0)) == int(poll_id):
                    if active_only and it.get("closed"):
                        return None
                    return it
            return None
        cand = [x for x in lst if not x.get("closed")] if active_only else list(lst)
        return cand[-1] if cand else None

    def list_polls(
        self, umo: str, *, active_only: bool = False
    ) -> list[dict[str, Any]]:
        lst = self.polls.get(umo, [])
        return [x for x in lst if not x.get("closed")] if active_only else list(lst)

    def cast_vote(
        self,
        umo: str,
        poll_id: int,
        user_id: str,
        user_name: str,
        choices: list[int],
        *,
        allow_change: bool = True,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        poll = self.get_poll(umo, poll_id)
        if not poll:
            return False, f"未找到投票 #{poll_id}", None
        if poll.get("closed"):
            return False, f"投票 #{poll_id} 已结束，无法继续投票", poll
        opts = poll.get("options") or []
        uniq: list[int] = []
        for c in choices:
            if c < 1 or c > len(opts):
                return False, f"选项编号 {c} 超出范围（1~{len(opts)}）", poll
            if c not in uniq:
                uniq.append(c)
        if not uniq:
            return False, "请至少选择一个有效选项编号", poll
        max_c = int(poll.get("max_choices", 1))
        if len(uniq) > max_c:
            return False, f"该投票最多只能选择 {max_c} 项", poll
        uid = str(user_id)
        votes = poll.setdefault("votes", {})
        existed = uid in votes
        if existed and not allow_change:
            return False, "当前配置不允许修改已投选票", poll
        votes[uid] = {
            "name": str(user_name or uid)[:40],
            "choices": uniq,
            "ts": time.time(),
        }
        self.save_polls()
        verb = "已更新投票" if existed else "投票成功"
        return True, verb, poll

    def revoke_vote(self, umo: str, poll_id: int, user_id: str) -> tuple[bool, str]:
        poll = self.get_poll(umo, poll_id)
        if not poll:
            return False, f"未找到投票 #{poll_id}"
        if poll.get("closed"):
            return False, f"投票 #{poll_id} 已结束，无法撤回"
        uid = str(user_id)
        if uid not in poll.get("votes", {}):
            return False, f"你在投票 #{poll_id} 中尚未投票"
        poll["votes"].pop(uid, None)
        self.save_polls()
        return True, f"已撤回你在投票 #{poll_id} 中的选票"

    def close_poll(self, umo: str, poll_id: int) -> dict[str, Any] | None:
        poll = self.get_poll(umo, poll_id)
        if not poll:
            return None
        poll["closed"] = True
        poll["closed_at"] = time.time()
        self.save_polls()
        return poll

    def delete_poll(self, umo: str, poll_id: int) -> bool:
        lst = self.polls.get(umo, [])
        for i, it in enumerate(lst):
            if int(it.get("id", 0)) == int(poll_id):
                lst.pop(i)
                self.save_polls()
                return True
        return False

    # ==================== 活动报名（含候补自动递补） ====================

    def create_signup(
        self,
        umo: str,
        title: str,
        creator_id: str,
        creator_name: str,
        limit: int = 0,
        deadline_ts: float = 0.0,
    ) -> dict[str, Any]:
        lst = self.signups.setdefault(umo, [])
        item = {
            "id": self._next_id(lst),
            "title": title.strip()[:120],
            "limit": max(0, int(limit)),
            "creator_id": str(creator_id),
            "creator_name": str(creator_name or creator_id)[:40],
            "created_at": time.time(),
            "deadline_ts": float(deadline_ts or 0.0),
            "closed": False,
            "closed_at": 0.0,
            "members": [],  # [{"user_id", "name", "note", "ts"}]
            "waitlist": [],  # [{"user_id", "name", "note", "ts"}]
        }
        lst.append(item)
        if len(lst) > 80:
            active = [x for x in lst if not x.get("closed")]
            closed = [x for x in lst if x.get("closed")]
            self.signups[umo] = (
                closed[-(80 - len(active)) :] if len(active) < 80 else []
            ) + active
        self.save_signups()
        return item

    def get_signup(
        self, umo: str, sid: int | None = None, *, active_only: bool = False
    ) -> dict[str, Any] | None:
        lst = self.signups.get(umo, [])
        if sid is not None:
            for it in lst:
                if int(it.get("id", 0)) == int(sid):
                    if active_only and it.get("closed"):
                        return None
                    return it
            return None
        cand = [x for x in lst if not x.get("closed")] if active_only else list(lst)
        return cand[-1] if cand else None

    def list_signups(
        self, umo: str, *, active_only: bool = False
    ) -> list[dict[str, Any]]:
        lst = self.signups.get(umo, [])
        return [x for x in lst if not x.get("closed")] if active_only else list(lst)

    def join_signup(
        self,
        umo: str,
        sid: int,
        user_id: str,
        user_name: str,
        note: str = "",
    ) -> tuple[bool, str, bool, dict[str, Any] | None]:
        """返回 (ok, message, is_waitlisted, signup)"""
        sg = self.get_signup(umo, sid)
        if not sg:
            return False, f"未找到报名活动 #{sid}", False, None
        if sg.get("closed"):
            return False, f"活动 #{sid}「{sg['title']}」已截止报名", False, sg
        uid = str(user_id)
        name = str(user_name or uid)[:40]
        clean_note = note.strip()[:60]
        for m in sg.get("members", []):
            if m.get("user_id") == uid:
                if clean_note:
                    m["note"] = clean_note
                    self.save_signups()
                    return True, f"已更新你在活动 #{sid} 中的备注", False, sg
                return (
                    False,
                    f"你已在活动 #{sid}「{sg['title']}」的正式名单中",
                    False,
                    sg,
                )
        for w in sg.get("waitlist", []):
            if w.get("user_id") == uid:
                if clean_note:
                    w["note"] = clean_note
                    self.save_signups()
                    return True, f"已更新你在活动 #{sid} 候补席中的备注", True, sg
                return (
                    False,
                    f"你已在活动 #{sid}「{sg['title']}」的候补队列中",
                    True,
                    sg,
                )

        entry = {"user_id": uid, "name": name, "note": clean_note, "ts": time.time()}
        lim = int(sg.get("limit", 0))
        if lim > 0 and len(sg["members"]) >= lim:
            sg.setdefault("waitlist", []).append(entry)
            self.save_signups()
            pos = len(sg["waitlist"])
            return True, f"正式名额已满（{lim}人），已加入候补队列第 {pos} 位", True, sg
        sg.setdefault("members", []).append(entry)
        self.save_signups()
        return (
            True,
            f"报名成功！当前已报 {len(sg['members'])}"
            + (f"/{lim}" if lim > 0 else "")
            + " 人",
            False,
            sg,
        )

    def leave_signup(
        self, umo: str, sid: int, user_id: str
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """返回 (ok, message, promoted_member_or_None)"""
        sg = self.get_signup(umo, sid)
        if not sg:
            return False, f"未找到报名活动 #{sid}", None
        if sg.get("closed"):
            return False, f"活动 #{sid} 已截止，无法取消报名", None
        uid = str(user_id)
        members = sg.get("members", [])
        for i, m in enumerate(members):
            if m.get("user_id") == uid:
                members.pop(i)
                promoted = None
                wl = sg.get("waitlist", [])
                lim = int(sg.get("limit", 0))
                if wl and (lim == 0 or len(members) < lim):
                    promoted = wl.pop(0)
                    members.append(promoted)
                self.save_signups()
                msg = f"已取消活动 #{sid}「{sg['title']}」的报名"
                if promoted:
                    msg += f"\n🎉 候补成员 {promoted['name']} 已自动递补进入正式名单！"
                return True, msg, promoted
        wl = sg.get("waitlist", [])
        for i, w in enumerate(wl):
            if w.get("user_id") == uid:
                wl.pop(i)
                self.save_signups()
                return True, f"已退出活动 #{sid}「{sg['title']}」的候补队列", None
        return False, f"你尚未报名活动 #{sid}", None

    def close_signup(self, umo: str, sid: int) -> dict[str, Any] | None:
        sg = self.get_signup(umo, sid)
        if not sg:
            return None
        sg["closed"] = True
        sg["closed_at"] = time.time()
        self.save_signups()
        return sg

    # ==================== 公平抽奖 ====================

    def create_lottery(
        self,
        umo: str,
        prize: str,
        creator_id: str,
        creator_name: str,
        winner_count: int = 1,
        deadline_ts: float = 0.0,
    ) -> dict[str, Any]:
        lst = self.lotteries.setdefault(umo, [])
        item = {
            "id": self._next_id(lst),
            "prize": prize.strip()[:120],
            "winner_count": max(1, min(50, int(winner_count))),
            "creator_id": str(creator_id),
            "creator_name": str(creator_name or creator_id)[:40],
            "created_at": time.time(),
            "deadline_ts": float(deadline_ts or 0.0),
            "closed": False,
            "closed_at": 0.0,
            "participants": {},  # user_id -> {"name": str, "ts": float}
            "winners": [],  # [{"user_id", "name"}]
        }
        lst.append(item)
        if len(lst) > 80:
            active = [x for x in lst if not x.get("closed")]
            closed = [x for x in lst if x.get("closed")]
            self.lotteries[umo] = (
                closed[-(80 - len(active)) :] if len(active) < 80 else []
            ) + active
        self.save_lotteries()
        return item

    def get_lottery(
        self, umo: str, lid: int | None = None, *, active_only: bool = False
    ) -> dict[str, Any] | None:
        lst = self.lotteries.get(umo, [])
        if lid is not None:
            for it in lst:
                if int(it.get("id", 0)) == int(lid):
                    if active_only and it.get("closed"):
                        return None
                    return it
            return None
        cand = [x for x in lst if not x.get("closed")] if active_only else list(lst)
        return cand[-1] if cand else None

    def join_lottery(
        self, umo: str, lid: int, user_id: str, user_name: str
    ) -> tuple[bool, str, dict[str, Any] | None]:
        lt = self.get_lottery(umo, lid)
        if not lt:
            return False, f"未找到抽奖 #{lid}", None
        if lt.get("closed"):
            return False, f"抽奖 #{lid}「{lt['prize']}」已开奖结束", lt
        uid = str(user_id)
        parts = lt.setdefault("participants", {})
        if uid in parts:
            return (
                False,
                f"你已经参加过抽奖 #{lid}「{lt['prize']}」啦（当前共 {len(parts)} 人参与）",
                lt,
            )
        parts[uid] = {"name": str(user_name or uid)[:40], "ts": time.time()}
        self.save_lotteries()
        return (
            True,
            f"🎟️ 参与抽奖 #{lid}「{lt['prize']}」成功！当前共 {len(parts)} 人参与",
            lt,
        )

    def draw_lottery(
        self, umo: str, lid: int
    ) -> tuple[bool, str, dict[str, Any] | None]:
        lt = self.get_lottery(umo, lid)
        if not lt:
            return False, f"未找到抽奖 #{lid}", None
        if lt.get("closed"):
            return False, f"抽奖 #{lid} 已经开过奖了", lt
        parts = lt.get("participants") or {}
        entries = [
            {"user_id": uid, "name": info.get("name", uid)}
            for uid, info in parts.items()
        ]
        lt["closed"] = True
        lt["closed_at"] = time.time()
        if not entries:
            lt["winners"] = []
            self.save_lotteries()
            return True, "无人参与，本次抽奖已流拍结束", lt
        k = min(int(lt.get("winner_count", 1)), len(entries))
        rng = secrets.SystemRandom()
        lt["winners"] = rng.sample(entries, k)
        self.save_lotteries()
        return True, "开奖完成", lt

    def find_expired(
        self, now_ts: float | None = None
    ) -> dict[str, list[tuple[str, dict[str, Any]]]]:
        """查找全部已到达截止时间但尚未结单的投票、报名与抽奖。"""
        now = time.time() if now_ts is None else now_ts
        expired: dict[str, list[tuple[str, dict[str, Any]]]] = {
            "polls": [],
            "signups": [],
            "lotteries": [],
        }
        for umo, items in list(self.polls.items()):
            for it in items:
                dl = float(it.get("deadline_ts", 0) or 0)
                if not it.get("closed") and dl > 0 and now >= dl:
                    expired["polls"].append((umo, it))
        for umo, items in list(self.signups.items()):
            for it in items:
                dl = float(it.get("deadline_ts", 0) or 0)
                if not it.get("closed") and dl > 0 and now >= dl:
                    expired["signups"].append((umo, it))
        for umo, items in list(self.lotteries.items()):
            for it in items:
                dl = float(it.get("deadline_ts", 0) or 0)
                if not it.get("closed") and dl > 0 and now >= dl:
                    expired["lotteries"].append((umo, it))
        return expired

    def stats_overview(self) -> dict[str, int]:
        polls_all = sum(len(v) for v in self.polls.values())
        polls_act = sum(
            1 for v in self.polls.values() for x in v if not x.get("closed")
        )
        signups_all = sum(len(v) for v in self.signups.values())
        signups_act = sum(
            1 for v in self.signups.values() for x in v if not x.get("closed")
        )
        lotteries_all = sum(len(v) for v in self.lotteries.values())
        lotteries_act = sum(
            1 for v in self.lotteries.values() for x in v if not x.get("closed")
        )
        return {
            "polls_total": polls_all,
            "polls_active": polls_act,
            "signups_total": signups_all,
            "signups_active": signups_act,
            "lotteries_total": lotteries_all,
            "lotteries_active": lotteries_act,
        }
