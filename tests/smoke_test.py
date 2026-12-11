"""
多设备改造冒烟测试（本地跑，不依赖 Switch 硬件）

用法：
    pip install fastapi uvicorn apscheduler aiosqlite httpx
    python tests/smoke_test.py

模拟三台 Switch 心跳 + 管理端下发命令，验证状态/队列按设备隔离。
"""

import os
import sys
import tempfile
from pathlib import Path

SERVER_DIR = Path(__file__).resolve().parent.parent / "switch-pctltcp-remoteandlocal" / "server"
sys.path.insert(0, str(SERVER_DIR))

_DB = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
_DB.close()
os.environ["DB_PATH"] = _DB.name
os.environ["PSK_SWITCH"] = "sw-test-token"
os.environ["PSK_ADMIN"] = "adm-test-token"
os.environ["WEEKLY_RESET_ENABLED"] = "false"
os.environ["DEVICE_ALIASES"] = "BAT-AAAAAAAAAAAA:客厅,BAT-BBBBBBBBBBBB:卧室"

import app as srv                      # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

SW = {"Authorization": "Bearer sw-test-token"}
ADM = {"Authorization": "Bearer adm-test-token"}
DEVICES = [
    ("BAT-AAAAAAAAAAAA", "客厅", 30, 10),
    ("BAT-BBBBBBBBBBBB", "卧室", 60, 25),
    ("BAT-CCCCCCCCCCCC", "书房", 120, 0),
]

# 长轮询超时调短，避免测试等待 20 秒
srv.LONG_POLL_TIMEOUT = 0.2


def beat(client, did, name, limit, played, ack=None):
    body = {
        "uptime": 123, "version": "2.1.0",
        "device_id": did, "device_name": name, "battery_lot": "LOT-" + did[-4:],
        "today_limit": limit, "today_played": played,
        "today_remaining": limit - played,
        "weekly_limits": [30, 30, 30, 30, 30, 60, 60],
    }
    if ack:
        body["last_executed_cmd_id"] = ack[0]
        body["last_executed_result"] = ack[1]
    r = client.post("/heartbeat", json=body, headers=SW)
    assert r.status_code == 200, r.text
    return r.json()


def main():
    with TestClient(srv.app) as c:
        # 1) 三台设备首次心跳 -> 自动登记，各自状态独立
        for did, name, limit, played in DEVICES:
            j = beat(c, did, name, limit, played)
            assert j["device_id"] == did
            assert j["command"] is None

        devs = c.get("/admin/devices", headers=ADM).json()
        assert devs["count"] == 3, devs
        print("[OK] 三台设备自动登记")

        # 2) 每台机器的今日数据互不覆盖
        st_a = c.get("/admin/status?device=BAT-AAAAAAAAAAAA", headers=ADM).json()
        st_b = c.get("/admin/status?device=BAT-BBBBBBBBBBBB", headers=ADM).json()
        assert st_a["switch_last_seen"]["today_limit"] == 30, st_a
        assert st_b["switch_last_seen"]["today_limit"] == 60, st_b
        assert st_a["switch_last_seen"]["device_name"] == "客厅", st_a
        assert len(st_a["devices"]) == 3
        print("[OK] 状态按设备隔离（30 / 60 / 120，别名生效）")

        # 3) 只对选中设备下发 -> 只有该设备的心跳拿到命令
        p = c.post("/admin/command", json={
            "action": "add_minutes", "value": 15,
            "device_id": "BAT-AAAAAAAAAAAA",
        }, headers=ADM)
        assert p.status_code == 200, p.text
        cmd_id = p.json()["cmd_id"]

        got_a = beat(c, *DEVICES[0])
        got_b = beat(c, *DEVICES[1])
        got_c = beat(c, *DEVICES[2])
        assert got_a["command"] and got_a["command"]["cmd_id"] == cmd_id, got_a
        assert got_a["command"]["action"] == "add_minutes"
        assert got_b["command"] is None and got_c["command"] is None, (got_b, got_c)
        print("[OK] 命令只投递给选中设备，另外两台不受影响")

        # 4) ACK 只更新 A 的记录
        beat(c, *DEVICES[0], ack=(cmd_id, "success"))
        recs = c.get("/admin/status?device=BAT-AAAAAAAAAAAA", headers=ADM).json()["command_records"]
        mine = [r for r in recs if r["cmd_id"] == cmd_id]
        assert mine and mine[0]["status"] == "acked", mine
        assert mine[0]["device_id"] == "BAT-AAAAAAAAAAAA"
        print("[OK] ACK 回执按设备归档")

        # 5) 老客户端（无 device_id）落到兼容设备 default
        legacy = c.post("/heartbeat", json={"uptime": 1}, headers=SW).json()
        assert legacy["device_id"] == "default"
        assert c.get("/admin/devices", headers=ADM).json()["count"] == 4
        print("[OK] 旧版客户端向后兼容")

        # 6) 广播模式（显式 all）
        b = c.post("/admin/command", json={
            "action": "set_day_limit", "value": 45, "device_id": "all",
        }, headers=ADM)
        assert b.status_code == 200 and len(b.json()["cmd_ids"]) >= 4, b.text
        print("[OK] 显式 all 广播为每台生成独立 cmd_id")

        # 7) 健康检查 / 面板
        h = c.get("/health").json()
        assert h["devices_total"] == 4 and h["devices_online"] == 4, h
        html = c.get("/?key=adm-test-token").text
        assert "device-select" in html and "device_id" in html
        print("[OK] /health 与多设备面板")

        # 8) SQLite 真的写入了 device_id 列
        import sqlite3
        con = sqlite3.connect(_DB.name)
        cols = [r[1] for r in con.execute("PRAGMA table_info(commands)")]
        rows = con.execute("SELECT device_id, count(*) FROM commands GROUP BY device_id").fetchall()
        con.close()
        assert "device_id" in cols, cols
        print("[OK] SQLite device_id 列与分组数据:", rows)

    # 9) 旧版 v2.0 数据库（没有 device_id 列）能自动迁移
    old_db = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    old_db.close()
    import sqlite3
    con = sqlite3.connect(old_db.name)
    con.executescript("""
        CREATE TABLE commands (
            cmd_id TEXT PRIMARY KEY, action TEXT NOT NULL, value INTEGER DEFAULT 0,
            params TEXT DEFAULT '{}', status TEXT DEFAULT 'pending', created_at REAL NOT NULL,
            delivered_at REAL, acked_at REAL, error_msg TEXT,
            source TEXT DEFAULT 'manual', retry_count INTEGER DEFAULT 0
        );
        CREATE TABLE audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT, time TEXT NOT NULL, cmd_id TEXT NOT NULL,
            event TEXT NOT NULL, detail TEXT DEFAULT '', source TEXT DEFAULT 'system'
        );
        INSERT INTO commands (cmd_id, action, created_at, status) VALUES ('cmd-old-1', 'add_minutes', 1.0, 'pending');
    """)
    con.commit()
    con.close()

    import asyncio
    import db as dbmod
    dbmod.DB_PATH = old_db.name

    async def _migrate():
        conn = await dbmod.init_db()
        cur = await conn.execute("PRAGMA table_info(commands)")
        names = [r["name"] for r in await cur.fetchall()]
        recs = await dbmod.load_pending_commands(conn)
        await conn.close()
        return names, recs

    names, recs = asyncio.run(_migrate())
    assert "device_id" in names, names
    assert recs and recs[0].device_id == "default", recs
    print("[OK] 旧版单设备数据库自动迁移，未完成任务归属 default 设备")

    print("\n全部冒烟测试通过 ✅")


if __name__ == "__main__":
    main()
