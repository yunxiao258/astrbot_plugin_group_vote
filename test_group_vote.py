"""astrbot_plugin_group_vote 单元测试：投票、报名候补递补、公平抽奖、自动结单、权限与中枢协议。"""

import asyncio
import json
import os
import re
import shutil
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from astrbot_plugin_group_vote.main import PLUGIN_VERSION, GroupVotePlugin


class _FakeContext:
    def __init__(self) -> None:
        self.sent: list[tuple[str, object]] = []

    async def send_message(self, umo, chain):
        self.sent.append((umo, chain))


class _FakeEvent:
    def __init__(
        self,
        text: str,
        uid: str = "u1",
        name: str = "小明",
        umo: str = "onebot:GroupMessage:10001",
        admin: bool = False,
    ) -> None:
        self.message_str = text
        self.unified_msg_origin = umo
        self.session = umo
        self._uid = uid
        self._name = name
        self._admin = admin

    def get_sender_id(self):
        return self._uid

    def get_sender_name(self):
        return self._name

    def get_group_id(self):
        return (
            self.unified_msg_origin.rsplit(":", 1)[-1]
            if ":GroupMessage:" in self.unified_msg_origin
            else ""
        )

    def is_admin(self):
        return self._admin

    def chain_result(self, chain):
        return "".join(getattr(c, "text", str(c)) for c in chain)


class TestGroupVote(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="gvote_test_")
        self.ctx = _FakeContext()
        self.plugin = GroupVotePlugin(self.ctx, config={}, data_dir=self.tmp)

    def tearDown(self) -> None:
        asyncio.run(self.plugin.terminate())
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_schema_covers_all_config_keys(self) -> None:
        pdir = os.path.dirname(os.path.abspath(__file__))
        with open(os.path.join(pdir, "_conf_schema.json"), encoding="utf-8-sig") as f:
            schema = json.load(f)
        with open(os.path.join(pdir, "main.py"), encoding="utf-8-sig") as f:
            src = f.read()
        used = set(re.findall(r'_cfg_(?:int|bool)\("([^"]+)"', src))
        used |= set(re.findall(r'self\.config\.get\("([^"]+)"', src))
        self.assertEqual(used, set(schema.keys()))

    def test_poll_multi_anonymous_revoke_and_close(self) -> None:
        async def _run():
            # 发起多选匿名投票
            r = await self.plugin.cmd_vote(
                _FakeEvent(
                    "/投票 发起 周末团建 | 烧烤 | 密室 | 桌游 --多选=2 --匿名 --限时=30m",
                    uid="u1",
                    name="房主",
                )
            )
            self.assertIn("投票创建成功", r)
            self.assertIn("最多选2项 / 匿名", r)

            # 投票（含重复序号应自动去重展示）
            r2 = await self.plugin.cmd_vote(
                _FakeEvent("/投票 1 2 2", uid="u2", name="小红")
            )
            self.assertIn("投票成功", r2)
            self.assertIn("（#1：2.密室）", r2)
            # 匿名模式不应泄露投票人姓名
            self.assertNotIn("小红", r2)

            # 超过多选上限拦截
            r3 = await self.plugin.cmd_vote(
                _FakeEvent("/投票 1 1 2 3", uid="u3", name="小刚")
            )
            self.assertIn("最多只能选择 2 项", r3)

            # 撤回选票
            r4 = await self.plugin.cmd_vote(
                _FakeEvent("/投票 撤回 1", uid="u2", name="小红")
            )
            self.assertIn("已撤回", r4)

            # 非发起人/非管理员不可结束
            r5 = await self.plugin.cmd_vote(
                _FakeEvent("/投票 结束 1", uid="u2", name="小红", admin=False)
            )
            self.assertIn("仅投票发起人或管理员", r5)

            # 发起人可结束
            r6 = await self.plugin.cmd_vote(
                _FakeEvent("/投票 结束 1", uid="u1", name="房主")
            )
            self.assertIn("已手动结单", r6)

        asyncio.run(_run())

    def test_signup_capacity_and_waitlist_promotion(self) -> None:
        async def _run():
            r1 = await self.plugin.cmd_signup(
                _FakeEvent("/报名 发起 羽毛球局 2", uid="u1", name="队长")
            )
            self.assertIn("活动报名已开启", r1)

            self.assertIn(
                "报名成功",
                await self.plugin.cmd_signup(
                    _FakeEvent("/报名 参加 1 自带球拍", uid="u1", name="队长")
                ),
            )
            self.assertIn(
                "报名成功",
                await self.plugin.cmd_signup(
                    _FakeEvent("/报名 参加 1", uid="u2", name="阿强")
                ),
            )
            # 第 3 人自动进入候补队列
            r_wl = await self.plugin.cmd_signup(
                _FakeEvent("/报名 参加 1 晚10分钟", uid="u3", name="小美")
            )
            self.assertIn("候补队列第 1 位", r_wl)

            # u2 取消报名 -> u3 自动递补
            r_lv = await self.plugin.cmd_signup(
                _FakeEvent("/报名 取消 1", uid="u2", name="阿强")
            )
            self.assertIn("小美 已自动递补", r_lv)

            sg = self.plugin.store.get_signup("onebot:GroupMessage:10001", 1)
            self.assertEqual([m["user_id"] for m in sg["members"]], ["u1", "u3"])
            self.assertEqual(sg["waitlist"], [])

        asyncio.run(_run())

    def test_lottery_draw_quick_pick_and_auto_deadline(self) -> None:
        async def _run():
            r_fast = await self.plugin.cmd_lottery(
                _FakeEvent("/抽奖 速抽 2 苹果 香蕉 橘子 葡萄")
            )
            self.assertIn("公平随机抽取结果（2/4）", r_fast)

            await self.plugin.cmd_lottery(
                _FakeEvent("/抽奖 发起 奶茶免单 1 --限时=1m", uid="u1", name="老板")
            )
            await self.plugin.cmd_lottery(
                _FakeEvent("/抽奖 参加 1", uid="u2", name="幸运鹅")
            )
            await self.plugin.cmd_lottery(
                _FakeEvent("/抽奖 参加 1", uid="u3", name="打工人")
            )

            # 模拟时间推进到截止之后 -> 自动结单并推送通知
            closed = await self.plugin.check_deadlines_once(now_ts=time.time() + 120)
            self.assertEqual(closed, 1)
            self.assertEqual(len(self.ctx.sent), 1)
            lt = self.plugin.store.get_lottery("onebot:GroupMessage:10001", 1)
            self.assertTrue(lt["closed"])
            self.assertEqual(len(lt["winners"]), 1)

        asyncio.run(_run())

    def test_hub_status_action_and_dirty_config(self) -> None:
        dirty = GroupVotePlugin(
            self.ctx,
            config={
                "max_active_polls_per_session": "bad",
                "allow_vote_change": "false",
            },
            data_dir=self.tmp,
        )
        self.assertEqual(dirty._cfg_int("max_active_polls_per_session", 5, 1), 5)
        self.assertFalse(dirty._cfg_bool("allow_vote_change", True))

        st = self.plugin.hub_status()
        self.assertEqual(st["version"], PLUGIN_VERSION)

        async def _run():
            c = await self.plugin.hub_action(
                "create_poll",
                {"umo": "g:1", "title": "吃啥", "options": ["火锅", "烤肉"]},
            )
            self.assertTrue(c["ok"])
            pid = c["data"]["id"]
            ov = await self.plugin.hub_action("get_overview", {})
            self.assertEqual(ov["data"]["polls_active"], 1)
            bad_int = await self.plugin.hub_action(
                "close_poll", {"umo": "g:1", "poll_id": "not_int"}
            )
            self.assertFalse(bad_int["ok"])
            cl = await self.plugin.hub_action(
                "close_poll", {"umo": "g:1", "poll_id": pid}
            )
            self.assertTrue(cl["ok"])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=1)
