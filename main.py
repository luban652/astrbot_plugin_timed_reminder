import json
import datetime
import asyncio
from typing import List, Dict, Any
from astrbot.api.event import filter, AstrMessageEvent, MessageChain
from astrbot.api.star import Context, Star
from astrbot.api import logger
from astrbot.api.event.filter import PermissionType
import astrbot.api.message_components as Comp

# 兼容 APScheduler 3.x 和 4.x
try:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler as Scheduler
except ImportError:
    from apscheduler.schedulers.asyncio import AsyncioScheduler as Scheduler
from apscheduler.triggers.interval import IntervalTrigger


class TimedReminderPlugin(Star):
    def __init__(self, context: Context, config: Any = None):
        super().__init__(context)
        # 规范配置处理
        self.config = config if config else {}
        self.scheduler = Scheduler(timezone=self.config.get("default_timezone", "Asia/Shanghai"))
        self.reminders_key = "active_reminders"
        
        # 引入异步锁，保证任务操作原子性
        self.lock = asyncio.Lock()
        
        # 运行时任务存储：{task_id: {data}}
        self.tasks: Dict[str, Dict[str, Any]] = {}
        
        self.scheduler.start()
        
        # 创建异步任务来恢复数据
        asyncio.create_task(self._load_and_restore_tasks())

    async def _load_and_restore_tasks(self):
        """从持久化存储中恢复任务"""
        if not self.config.get("enable_persistence", True):
            return

        async with self.lock:
            try:
                stored_data = await self.get_kv_data(self.reminders_key)
                if stored_data:
                    saved_tasks = json.loads(stored_data)
                    for task_id, info in saved_tasks.items():
                        # 核心修复：同步更新内存字典
                        self.tasks[task_id] = info
                        # 重新加入调度器
                        await self._add_task_to_scheduler_logic(task_id, info)
                    
                    if self.config.get("log_tasks_on_startup", False):
                        logger.info(f"[TimedReminder] 已成功恢复 {len(saved_tasks)} 个提醒任务。")
            except (json.JSONDecodeError, Exception) as e:
                logger.error(f"[TimedReminder] 恢复任务过程中发生错误: {e}")

    async def _save_tasks(self):
        """持久化任务到 KV 存储（假设调用方已持有锁）"""
        if self.config.get("enable_persistence", True):
            await self.put_kv_data(self.reminders_key, json.dumps(self.tasks))

    def _get_next_task_id(self) -> str:
        """获取下一个可用的最小数字ID（顺延重用）"""
        if not self.tasks:
            return "1"
        
        # 获取所有已存在的数字ID
        existing_ids = set()
        for tid in self.tasks.keys():
            try:
                existing_ids.add(int(tid))
            except ValueError:
                pass
        
        if not existing_ids:
            return "1"
        
        # 从1开始找第一个不存在的ID
        i = 1
        while i in existing_ids:
            i += 1
        
        return str(i)

    async def _add_task_to_scheduler_logic(self, task_id: str, info: Dict[str, Any]):
        """内部调度逻辑：解析时间并添加 Job"""
        start_time_str = info['start_time']
        interval_min = info['interval']
        
        now = datetime.datetime.now(self.scheduler.timezone)
        try:
            hour, minute = map(int, start_time_str.split(':'))
            start_date = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
            
            if start_date < now:
                start_date += datetime.timedelta(days=1)

            self.scheduler.add_job(
                self._execute_reminder,
                trigger=IntervalTrigger(minutes=interval_min, start_date=start_date, timezone=self.scheduler.timezone),
                args=[task_id],
                id=task_id,
                replace_existing=True
            )
        except ValueError as e:
            logger.error(f"[TimedReminder] 任务 {task_id} 时间解析失败: {e}")

    async def _execute_reminder(self, task_id: str):
        """触发提醒时的回调函数"""
        # 并发安全地获取任务信息
        async with self.lock:
            info = self.tasks.get(task_id)
        
        if not info:
            return

        try:
            template = self.config.get("reminder_style_template", "⏰ 定时提醒时间到啦！\n内容：{{content}}")
            content = template.replace("{{content}}", info['content'])
            
            # 修复：使用正确的 at 方式
            chain = MessageChain([
                Comp.At(qq=info['user_id']),
                Comp.Plain(f"\n{content}")
            ])
            
            # 发送消息，不持有锁以防阻塞
            await self.context.send_message(info['umo'], chain)
        except Exception as e:
            logger.error(f"[TimedReminder] 执行任务 {task_id} 发送失败: {e}")

    def _is_admin(self, event: AstrMessageEvent) -> bool:
        """判断用户是否为管理员"""
        try:
            # 尝试多种方式判断管理员权限
            if hasattr(event, 'get_permission_type'):
                return event.get_permission_type() >= PermissionType.ADMIN
            elif hasattr(event, 'is_admin'):
                return event.is_admin()
            elif hasattr(event, 'permission_type'):
                return event.permission_type >= PermissionType.ADMIN
            else:
                # 默认只有主人是管理员，可以通过配置设置管理员列表
                # 这里简单处理：返回 False，只允许用户管理自己的任务
                return False
        except Exception:
            return False

    @filter.command("提醒帮助")
    async def reminder_help(self, event: AstrMessageEvent):
        """查看定时提醒插件的使用帮助指南"""
        help_text = (
            "📌 定时提醒使用指南\n"
            "━━━━━━━━━━━━━━\n"
            "1️⃣ 设定提醒\n"
            "格式：/设定提醒 [HH:MM] [间隔分钟] [内容]\n"
            "示例：/设定提醒 09:30 60 喝水\n\n"
            "2️⃣ 查看提醒\n"
            "格式：/查看提醒\n\n"
            "3️⃣ 删除提醒\n"
            "格式：/删除提醒 [任务ID]"
        )
        yield event.plain_result(help_text)

    @filter.command("设定提醒")
    async def set_reminder(self, event: AstrMessageEvent, start_time: str, interval: int, content: str):
        """设定定时提醒"""
        try:
            h, m = map(int, start_time.split(':'))
            if not (0 <= h < 24 and 0 <= m < 60): raise ValueError
        except (ValueError, IndexError):
            yield event.plain_result("❌ 时间格式错误，请使用 HH:MM (例如 08:30)。")
            return

        min_interval = self.config.get("min_interval_minutes", 1)
        if interval < min_interval:
            yield event.plain_result(f"❌ 提醒间隔不能小于 {min_interval} 分钟。")
            return

        user_id = event.get_sender_id()
        
        async with self.lock:
            user_tasks = [tid for tid, info in self.tasks.items() if info['user_id'] == user_id]
            if len(user_tasks) >= self.config.get("max_reminders_per_user", 5):
                yield event.plain_result("❌ 您创建的提醒任务数量已达上限。")
                return

            # 使用顺延的数字ID
            task_id = self._get_next_task_id()
            
            info = {
                "task_id": task_id,
                "user_id": user_id,
                "user_name": event.get_sender_name(),
                "umo": event.unified_msg_origin,
                "start_time": start_time,
                "interval": interval,
                "content": content
            }

            self.tasks[task_id] = info
            await self._add_task_to_scheduler_logic(task_id, info)
            await self._save_tasks()
        
        yield event.plain_result(f"✅ 提醒设置成功！\n任务ID：{task_id}\n首次提醒时间：{start_time}\n后续间隔：{interval}分钟")

    @filter.command("查看提醒")
    async def list_reminders(self, event: AstrMessageEvent):
        """列出当前所有活跃的定时提醒"""
        async with self.lock:
            if not self.tasks:
                yield event.plain_result("📭 当前没有任何活跃的提醒任务。")
                return

            # 使用辅助方法判断管理员
            is_admin = self._is_admin(event)
            user_id = event.get_sender_id()
            
            msg_list = ["📋 当前活跃提醒任务："]
            count = 0
            
            # 按数字ID排序显示
            sorted_tasks = sorted(self.tasks.items(), key=lambda x: int(x[0]) if x[0].isdigit() else 0)
            
            for tid, info in sorted_tasks:
                if not is_admin and info['user_id'] != user_id:
                    continue
                
                count += 1
                msg_list.append(f"- [{tid}] {info['start_time']} 每{info['interval']}min: {info['content'][:15]}...")
        
        if count == 0:
            yield event.plain_result("📭 暂无您可以查看的提醒任务。")
        else:
            yield event.plain_result("\n".join(msg_list))

    @filter.command("删除提醒")
    async def delete_reminder(self, event: AstrMessageEvent, task_id: str):
        """通过ID删除特定的定时提醒"""
        async with self.lock:
            if task_id not in self.tasks:
                yield event.plain_result(f"❌ 未找到 ID 为 {task_id} 的任务。")
                return

            info = self.tasks[task_id]
            # 使用辅助方法判断管理员
            is_admin = self._is_admin(event)
            
            if not is_admin and info['user_id'] != event.get_sender_id():
                yield event.plain_result("❌ 您没有权限删除他人的提醒任务。")
                return

            try:
                if self.scheduler.get_job(task_id):
                    self.scheduler.remove_job(task_id)
            except Exception as e:
                logger.warning(f"[TimedReminder] 移除调度 Job 失败: {e}")
                
            del self.tasks[task_id]
            await self._save_tasks()
            
        yield event.plain_result(f"🗑️ 任务 {task_id} 已成功删除。")

    async def terminate(self):
        """插件卸载时安全停止调度器"""
        if self.scheduler.running:
            self.scheduler.shutdown()