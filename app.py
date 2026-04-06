#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Signal Leaderboard - Telegram信号群排行榜系统
Port: 5120
功能: 用户绑定TG账号 → 添加信号群 → 自动监听解析信号 → 模拟交易 → 排行榜
"""

import os
import re
import json
import time
import hmac
import hashlib
import asyncio
import logging
import threading
from datetime import datetime, timedelta, timezone
from functools import wraps

from flask import Flask, request, jsonify, redirect, url_for, render_template_string, session, g
import pymysql
from pymysql.cursors import DictCursor
import requests

# ===== 可选依赖 =====
try:
    from telethon import TelegramClient, events
    from telethon.sessions import StringSession
    TELETHON_AVAILABLE = True
except ImportError:
    TELETHON_AVAILABLE = False

# ===== Config =====
PORT = int(os.environ.get('SL_PORT', 5120))
SECRET_KEY = os.environ.get('SL_SECRET', 'signal-leaderboard-secret-key-2026')
INITIAL_CAPITAL = 10000.0
POSITION_PCT = 0.10  # 每笔用10%资金
DEFAULT_LEVERAGE = 10
BINANCE_API = 'https://fapi.binance.com'

DB_CONFIG = {
    'host': os.environ.get('SL_DB_HOST', '127.0.0.1'),
    'port': int(os.environ.get('SL_DB_PORT', 3306)),
    'user': os.environ.get('SL_DB_USER', 'saas_user'),
    'password': os.environ.get('SL_DB_PASS', 'SaasTrade2026xK9m'),
    'database': os.environ.get('SL_DB_NAME', 'signal_leaderboard'),
    'charset': 'utf8mb4',
    'cursorclass': DictCursor,
    'autocommit': True,
}

# ===== App =====
app = Flask(__name__)
app.secret_key = SECRET_KEY
app.permanent_session_lifetime = timedelta(days=30)

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
log = logging.getLogger('signal-leaderboard')

# ===== Telegram监听管理 =====
tg_listeners = {}  # user_id -> { 'client': TelegramClient, 'loop': asyncio.loop, 'thread': Thread, 'groups': {...} }

# ===== Database =====

def get_db():
    conn = pymysql.connect(**DB_CONFIG)
    return conn

def db_execute(sql, params=None, fetchone=False, fetchall=False):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            if fetchone:
                return cur.fetchone()
            if fetchall:
                return cur.fetchall()
            return cur.lastrowid
    finally:
        conn.close()

def db_executemany(sql, params_list):
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.executemany(sql, params_list)
    finally:
        conn.close()

def init_db():
    """创建数据库和表"""
    # 先连接不指定database，创建database
    cfg = {k: v for k, v in DB_CONFIG.items() if k != 'database'}
    cfg['cursorclass'] = DictCursor
    conn = pymysql.connect(**cfg)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS `{DB_CONFIG['database']}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
    finally:
        conn.close()

    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    username VARCHAR(50) UNIQUE NOT NULL,
                    password_hash VARCHAR(128) NOT NULL,
                    tg_api_id VARCHAR(20),
                    tg_api_hash VARCHAR(64),
                    tg_phone VARCHAR(20),
                    tg_session TEXT,
                    tg_connected TINYINT DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            ''')
            cur.execute('''
                CREATE TABLE IF NOT EXISTS tg_groups (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    user_id INT NOT NULL,
                    group_name VARCHAR(200) NOT NULL,
                    group_username VARCHAR(200),
                    capital DOUBLE DEFAULT 10000,
                    status ENUM('active','paused','error') DEFAULT 'active',
                    total_pnl DOUBLE DEFAULT 0,
                    total_trades INT DEFAULT 0,
                    win_trades INT DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users(id),
                    UNIQUE KEY uq_user_group (user_id, group_username)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            ''')
            cur.execute('''
                CREATE TABLE IF NOT EXISTS signals (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    group_id INT NOT NULL,
                    source VARCHAR(20) DEFAULT 'telegram',
                    raw_message TEXT,
                    symbol VARCHAR(30),
                    direction ENUM('LONG','SHORT'),
                    entry_price DOUBLE,
                    stop_loss DOUBLE,
                    take_profit DOUBLE,
                    leverage INT DEFAULT 10,
                    parsed TINYINT DEFAULT 0,
                    parse_error TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    FOREIGN KEY (group_id) REFERENCES tg_groups(id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            ''')
            cur.execute('''
                CREATE TABLE IF NOT EXISTS trades (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    signal_id INT,
                    group_id INT NOT NULL,
                    symbol VARCHAR(30) NOT NULL,
                    direction ENUM('LONG','SHORT') NOT NULL,
                    entry_price DOUBLE NOT NULL,
                    current_price DOUBLE,
                    exit_price DOUBLE,
                    stop_loss DOUBLE,
                    take_profit DOUBLE,
                    leverage INT DEFAULT 10,
                    position_size DOUBLE,
                    margin_used DOUBLE,
                    pnl DOUBLE DEFAULT 0,
                    pnl_pct DOUBLE DEFAULT 0,
                    status ENUM('open','closed','liquidated') DEFAULT 'open',
                    close_reason VARCHAR(50),
                    opened_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    closed_at TIMESTAMP NULL,
                    FOREIGN KEY (signal_id) REFERENCES signals(id),
                    FOREIGN KEY (group_id) REFERENCES tg_groups(id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            ''')
            cur.execute('''
                CREATE TABLE IF NOT EXISTS daily_stats (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    group_id INT NOT NULL,
                    stat_date DATE NOT NULL,
                    capital DOUBLE,
                    daily_pnl DOUBLE DEFAULT 0,
                    trade_count INT DEFAULT 0,
                    win_count INT DEFAULT 0,
                    FOREIGN KEY (group_id) REFERENCES tg_groups(id),
                    UNIQUE KEY uq_group_date (group_id, stat_date)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            ''')
    finally:
        conn.close()
    log.info("Database initialized")

# ===== Auth =====

def hash_password(password):
    return hashlib.sha256(password.encode()).hexdigest()

def login_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        if 'user_id' not in session:
            if request.is_json or request.path.startswith('/api/'):
                return jsonify({'error': '请先登录'}), 401
            return redirect(url_for('login_page'))
        return f(*args, **kwargs)
    return decorated

def current_user():
    if 'user_id' in session:
        return db_execute("SELECT * FROM users WHERE id=%s", (session['user_id'],), fetchone=True)
    return None

# ===== 信号解析引擎 =====

SIGNAL_PATTERNS = [
    # 格式1: BTC LONG 65000 SL 63000 TP 68000
    re.compile(
        r'(?P<symbol>[A-Z]{2,10})(?:/USDT)?\s+'
        r'(?P<direction>LONG|SHORT|BUY|SELL)\s+'
        r'(?P<entry>[\d.]+)\s+'
        r'(?:SL|STOP|止损)\s*[:\s]*(?P<sl>[\d.]+)\s+'
        r'(?:TP|TARGET|目标)\s*[:\s]*(?P<tp>[\d.]+)',
        re.IGNORECASE
    ),
    # 格式2: 🟢 LONG BTC @ 65000 | SL 63000 | TP 68000
    re.compile(
        r'(?:🟢|🔴|📈|📉)?\s*(?P<direction>LONG|SHORT|BUY|SELL)\s+'
        r'(?P<symbol>[A-Z]{2,10})(?:/USDT)?\s*'
        r'[@at]*\s*(?P<entry>[\d.]+)\s*'
        r'[|/]\s*(?:SL|STOP)\s*[:\s]*(?P<sl>[\d.]+)\s*'
        r'[|/]\s*(?:TP|TARGET)\s*[:\s]*(?P<tp>[\d.]+)',
        re.IGNORECASE
    ),
    # 格式3: #BTC/USDT LONG Entry: 65000 Stop: 63000 Target: 68000
    re.compile(
        r'#?(?P<symbol>[A-Z]{2,10})(?:/USDT(?::USDT)?)?\s+'
        r'(?P<direction>LONG|SHORT|BUY|SELL)\s+'
        r'(?:Entry|入场|开仓)\s*[:\s]*(?P<entry>[\d.]+)\s+'
        r'(?:Stop|SL|止损)\s*[:\s]*(?P<sl>[\d.]+)\s+'
        r'(?:Target|TP|目标)\s*[:\s]*(?P<tp>[\d.]+)',
        re.IGNORECASE
    ),
    # 格式4: 做多BTC 65000 止损63000 止盈68000
    re.compile(
        r'(?P<direction>做多|做空|买入|卖出)(?P<symbol>[A-Z]{2,10})(?:/USDT)?\s*'
        r'(?P<entry>[\d.]+)\s+'
        r'(?:止损)\s*(?P<sl>[\d.]+)\s+'
        r'(?:止盈)\s*(?P<tp>[\d.]+)',
        re.IGNORECASE
    ),
    # 格式5: 宽松匹配 - symbol + direction + 3个数字
    re.compile(
        r'(?P<symbol>[A-Z]{2,10})(?:/USDT)?\s*'
        r'(?P<direction>LONG|SHORT|BUY|SELL|做多|做空)\s*'
        r'[:\s]*(?P<entry>[\d.]+)\s*[,/|\s]+'
        r'(?P<sl>[\d.]+)\s*[,/|\s]+'
        r'(?P<tp>[\d.]+)',
        re.IGNORECASE
    ),
]

# 杠杆提取
LEVERAGE_PATTERN = re.compile(r'(\d{1,3})\s*[xX×倍]', re.IGNORECASE)

def parse_signal(text):
    """解析信号文本，返回 dict 或 None"""
    if not text:
        return None
    text = text.strip()
    for pat in SIGNAL_PATTERNS:
        m = pat.search(text)
        if m:
            d = m.groupdict()
            direction = d.get('direction', '').upper()
            if direction in ('BUY', '做多', '买入'):
                direction = 'LONG'
            elif direction in ('SELL', '做空', '卖出'):
                direction = 'SHORT'
            elif not direction:
                continue

            symbol = d['symbol'].upper()
            if not symbol.endswith('USDT'):
                symbol = symbol + 'USDT'

            leverage = DEFAULT_LEVERAGE
            lev_m = LEVERAGE_PATTERN.search(text)
            if lev_m:
                leverage = min(int(lev_m.group(1)), 125)

            entry = float(d['entry'])
            sl = float(d['sl'])
            tp = float(d['tp'])

            # 基本校验
            if entry <= 0 or sl <= 0 or tp <= 0:
                continue
            if direction == 'LONG' and (sl >= entry or tp <= entry):
                continue
            if direction == 'SHORT' and (sl <= entry or tp >= entry):
                continue

            return {
                'symbol': symbol,
                'direction': direction,
                'entry_price': entry,
                'stop_loss': sl,
                'take_profit': tp,
                'leverage': leverage,
            }
    return None

# ===== 价格获取 =====

_price_cache = {}
_price_cache_time = {}

def get_price(symbol):
    """获取Binance合约最新价"""
    now = time.time()
    if symbol in _price_cache and now - _price_cache_time.get(symbol, 0) < 5:
        return _price_cache[symbol]
    try:
        r = requests.get(f'{BINANCE_API}/fapi/v1/ticker/price', params={'symbol': symbol}, timeout=5)
        if r.status_code == 200:
            price = float(r.json()['price'])
            _price_cache[symbol] = price
            _price_cache_time[symbol] = now
            return price
    except Exception as e:
        log.warning(f"获取价格失败 {symbol}: {e}")
    return _price_cache.get(symbol)

# ===== 模拟交易引擎 =====

def open_trade(signal_id, group_id, signal):
    """根据信号开仓"""
    group = db_execute("SELECT * FROM tg_groups WHERE id=%s", (group_id,), fetchone=True)
    if not group or group['status'] != 'active':
        return None

    capital = group['capital']
    margin = capital * POSITION_PCT
    if margin < 1:
        log.warning(f"Group {group_id} 资金不足: {capital}")
        return None

    # 检查是否有同symbol同方向的持仓
    existing = db_execute(
        "SELECT id FROM trades WHERE group_id=%s AND symbol=%s AND status='open'",
        (group_id, signal['symbol']), fetchone=True
    )
    if existing:
        return None

    position_size = margin * signal['leverage'] / signal['entry_price']

    trade_id = db_execute(
        """INSERT INTO trades (signal_id, group_id, symbol, direction, entry_price,
           current_price, stop_loss, take_profit, leverage, position_size, margin_used, status)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'open')""",
        (signal_id, group_id, signal['symbol'], signal['direction'],
         signal['entry_price'], signal['entry_price'],
         signal['stop_loss'], signal['take_profit'], signal['leverage'],
         position_size, margin)
    )
    log.info(f"开仓 Trade#{trade_id}: {signal['direction']} {signal['symbol']} @ {signal['entry_price']} (Group#{group_id})")
    return trade_id

def close_trade(trade, exit_price, reason):
    """平仓"""
    if trade['direction'] == 'LONG':
        pnl_pct = (exit_price - trade['entry_price']) / trade['entry_price'] * trade['leverage'] * 100
    else:
        pnl_pct = (trade['entry_price'] - exit_price) / trade['entry_price'] * trade['leverage'] * 100

    pnl = trade['margin_used'] * (pnl_pct / 100)

    db_execute(
        """UPDATE trades SET exit_price=%s, pnl=%s, pnl_pct=%s,
           status='closed', close_reason=%s, closed_at=NOW() WHERE id=%s""",
        (exit_price, pnl, pnl_pct, reason, trade['id'])
    )

    # 更新group统计
    is_win = 1 if pnl > 0 else 0
    db_execute(
        """UPDATE tg_groups SET capital=capital+%s, total_pnl=total_pnl+%s,
           total_trades=total_trades+1, win_trades=win_trades+%s WHERE id=%s""",
        (pnl, pnl, is_win, trade['group_id'])
    )

    # 更新daily_stats
    today = datetime.utcnow().strftime('%Y-%m-%d')
    existing = db_execute(
        "SELECT id FROM daily_stats WHERE group_id=%s AND stat_date=%s",
        (trade['group_id'], today), fetchone=True
    )
    if existing:
        db_execute(
            """UPDATE daily_stats SET daily_pnl=daily_pnl+%s, trade_count=trade_count+1,
               win_count=win_count+%s WHERE id=%s""",
            (pnl, is_win, existing['id'])
        )
    else:
        group = db_execute("SELECT capital FROM tg_groups WHERE id=%s", (trade['group_id'],), fetchone=True)
        db_execute(
            """INSERT INTO daily_stats (group_id, stat_date, capital, daily_pnl, trade_count, win_count)
               VALUES (%s, %s, %s, %s, 1, %s)""",
            (trade['group_id'], today, group['capital'], pnl, is_win)
        )

    log.info(f"平仓 Trade#{trade['id']}: {reason}, PnL={pnl:.2f} ({pnl_pct:.1f}%)")
    return pnl

def check_open_trades():
    """检查所有持仓的止盈止损"""
    trades = db_execute("SELECT * FROM trades WHERE status='open'", fetchall=True)
    if not trades:
        return

    symbols = list(set(t['symbol'] for t in trades))
    prices = {}
    for sym in symbols:
        p = get_price(sym)
        if p:
            prices[sym] = p

    for trade in trades:
        price = prices.get(trade['symbol'])
        if not price:
            continue

        # 更新当前价
        db_execute("UPDATE trades SET current_price=%s WHERE id=%s", (price, trade['id']))

        # 检查止盈止损
        if trade['direction'] == 'LONG':
            if price <= trade['stop_loss']:
                close_trade(trade, price, 'stop_loss')
            elif price >= trade['take_profit']:
                close_trade(trade, price, 'take_profit')
            # 爆仓检查
            elif (trade['entry_price'] - price) / trade['entry_price'] * trade['leverage'] >= 0.9:
                close_trade(trade, price, 'liquidated')
        else:  # SHORT
            if price >= trade['stop_loss']:
                close_trade(trade, price, 'stop_loss')
            elif price <= trade['take_profit']:
                close_trade(trade, price, 'take_profit')
            elif (price - trade['entry_price']) / trade['entry_price'] * trade['leverage'] >= 0.9:
                close_trade(trade, price, 'liquidated')

# ===== 后台任务 =====

def price_monitor_loop():
    """后台价格监控线程，每30秒检查止盈止损"""
    while True:
        try:
            check_open_trades()
        except Exception as e:
            log.error(f"价格监控异常: {e}")
        time.sleep(30)

# ===== Telegram 监听 =====

def _run_loop(loop):
    asyncio.set_event_loop(loop)
    loop.run_forever()

def start_tg_listener(user_id):
    """为用户启动Telegram监听"""
    if not TELETHON_AVAILABLE:
        log.warning("Telethon未安装，无法启动TG监听")
        return False

    user = db_execute("SELECT * FROM users WHERE id=%s", (user_id,), fetchone=True)
    if not user or not user['tg_api_id'] or not user['tg_session']:
        return False

    groups = db_execute(
        "SELECT * FROM tg_groups WHERE user_id=%s AND status='active'",
        (user_id,), fetchall=True
    )
    if not groups:
        return False

    # 如果已在运行，先停止
    stop_tg_listener(user_id)

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=_run_loop, args=(loop,), daemon=True)
    thread.start()

    async def setup():
        client = TelegramClient(
            StringSession(user['tg_session']),
            int(user['tg_api_id']),
            user['tg_api_hash']
        )
        await client.connect()
        if not await client.is_user_authorized():
            log.error(f"User#{user_id} TG session已失效")
            db_execute("UPDATE users SET tg_connected=0 WHERE id=%s", (user_id,))
            return None

        group_map = {}
        for g in groups:
            group_map[g['group_username'].lower()] = g['id']

        @client.on(events.NewMessage)
        async def handler(event):
            try:
                chat = await event.get_chat()
                chat_username = getattr(chat, 'username', '') or ''
                if chat_username.lower() not in group_map:
                    return

                gid = group_map[chat_username.lower()]
                text = event.raw_text
                if not text:
                    return

                # 保存原始信号
                signal_id = db_execute(
                    "INSERT INTO signals (group_id, raw_message) VALUES (%s, %s)",
                    (gid, text[:2000])
                )

                # 解析信号
                parsed = parse_signal(text)
                if parsed:
                    db_execute(
                        """UPDATE signals SET symbol=%s, direction=%s, entry_price=%s,
                           stop_loss=%s, take_profit=%s, leverage=%s, parsed=1 WHERE id=%s""",
                        (parsed['symbol'], parsed['direction'], parsed['entry_price'],
                         parsed['stop_loss'], parsed['take_profit'], parsed['leverage'], signal_id)
                    )
                    # 开仓
                    open_trade(signal_id, gid, parsed)
                else:
                    db_execute(
                        "UPDATE signals SET parse_error='无法解析信号格式' WHERE id=%s",
                        (signal_id,)
                    )
            except Exception as e:
                log.error(f"处理TG消息异常: {e}")

        log.info(f"User#{user_id} TG监听已启动, 监控 {len(groups)} 个群")
        return client

    future = asyncio.run_coroutine_threadsafe(setup(), loop)
    client = future.result(timeout=30)
    if client:
        tg_listeners[user_id] = {
            'client': client,
            'loop': loop,
            'thread': thread,
        }
        db_execute("UPDATE users SET tg_connected=1 WHERE id=%s", (user_id,))
        return True
    return False

def stop_tg_listener(user_id):
    """停止用户的TG监听"""
    if user_id in tg_listeners:
        listener = tg_listeners.pop(user_id)
        try:
            loop = listener['loop']
            asyncio.run_coroutine_threadsafe(listener['client'].disconnect(), loop)
            loop.call_soon_threadsafe(loop.stop)
        except Exception as e:
            log.warning(f"停止TG监听异常: {e}")
        db_execute("UPDATE users SET tg_connected=0 WHERE id=%s", (user_id,))

# ===== API Routes =====

@app.route('/api/login', methods=['POST'])
def api_login():
    data = request.json or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    if not username or not password:
        return jsonify({'error': '用户名和密码不能为空'}), 400

    user = db_execute("SELECT * FROM users WHERE username=%s", (username,), fetchone=True)
    if not user or user['password_hash'] != hash_password(password):
        return jsonify({'error': '用户名或密码错误'}), 401

    session.permanent = True
    session['user_id'] = user['id']
    session['username'] = user['username']
    return jsonify({'ok': True, 'username': user['username']})

@app.route('/api/register', methods=['POST'])
def api_register():
    data = request.json or {}
    username = data.get('username', '').strip()
    password = data.get('password', '')
    if not username or len(password) < 6:
        return jsonify({'error': '用户名不能为空，密码至少6位'}), 400

    existing = db_execute("SELECT id FROM users WHERE username=%s", (username,), fetchone=True)
    if existing:
        return jsonify({'error': '用户名已存在'}), 409

    uid = db_execute(
        "INSERT INTO users (username, password_hash) VALUES (%s, %s)",
        (username, hash_password(password))
    )
    session.permanent = True
    session['user_id'] = uid
    session['username'] = username
    return jsonify({'ok': True})

@app.route('/api/logout', methods=['POST'])
def api_logout():
    session.clear()
    return jsonify({'ok': True})

@app.route('/api/me')
@login_required
def api_me():
    user = current_user()
    return jsonify({
        'id': user['id'],
        'username': user['username'],
        'tg_connected': bool(user['tg_connected']),
        'tg_phone': user['tg_phone'] or '',
        'has_tg_config': bool(user['tg_api_id']),
    })

# ----- Telegram 配置 -----

@app.route('/api/tg/config', methods=['POST'])
@login_required
def api_tg_config():
    """保存TG API配置"""
    data = request.json or {}
    api_id = data.get('api_id', '').strip()
    api_hash = data.get('api_hash', '').strip()
    phone = data.get('phone', '').strip()
    if not api_id or not api_hash or not phone:
        return jsonify({'error': '请填写完整的Telegram配置'}), 400

    db_execute(
        "UPDATE users SET tg_api_id=%s, tg_api_hash=%s, tg_phone=%s WHERE id=%s",
        (api_id, api_hash, phone, session['user_id'])
    )
    return jsonify({'ok': True})

@app.route('/api/tg/send-code', methods=['POST'])
@login_required
def api_tg_send_code():
    """发送TG验证码"""
    if not TELETHON_AVAILABLE:
        return jsonify({'error': 'Telethon未安装'}), 500

    user = current_user()
    if not user['tg_api_id']:
        return jsonify({'error': '请先配置Telegram API'}), 400

    loop = asyncio.new_event_loop()

    async def send():
        client = TelegramClient(StringSession(), int(user['tg_api_id']), user['tg_api_hash'])
        await client.connect()
        result = await client.send_code_request(user['tg_phone'])
        sess = client.session.save()
        await client.disconnect()
        return result.phone_code_hash, sess

    try:
        phone_hash, sess_str = loop.run_until_complete(send())
        # 临时保存session
        session['tg_phone_hash'] = phone_hash
        session['tg_temp_session'] = sess_str
        return jsonify({'ok': True, 'message': '验证码已发送'})
    except Exception as e:
        return jsonify({'error': f'发送验证码失败: {str(e)}'}), 500
    finally:
        loop.close()

@app.route('/api/tg/verify', methods=['POST'])
@login_required
def api_tg_verify():
    """验证TG码并保存session"""
    if not TELETHON_AVAILABLE:
        return jsonify({'error': 'Telethon未安装'}), 500

    data = request.json or {}
    code = data.get('code', '').strip()
    password = data.get('password', '')  # 2FA密码(可选)
    if not code:
        return jsonify({'error': '请输入验证码'}), 400

    user = current_user()
    phone_hash = session.get('tg_phone_hash')
    temp_sess = session.get('tg_temp_session')
    if not phone_hash or not temp_sess:
        return jsonify({'error': '请先发送验证码'}), 400

    loop = asyncio.new_event_loop()

    async def verify():
        client = TelegramClient(StringSession(temp_sess), int(user['tg_api_id']), user['tg_api_hash'])
        await client.connect()
        try:
            await client.sign_in(user['tg_phone'], code, phone_code_hash=phone_hash)
        except Exception as e:
            if 'Two-steps verification' in str(e) or 'password' in str(e).lower():
                if password:
                    await client.sign_in(password=password)
                else:
                    await client.disconnect()
                    raise Exception('需要2FA密码')
            else:
                await client.disconnect()
                raise
        sess = client.session.save()
        await client.disconnect()
        return sess

    try:
        final_session = loop.run_until_complete(verify())
        db_execute(
            "UPDATE users SET tg_session=%s, tg_connected=1 WHERE id=%s",
            (final_session, session['user_id'])
        )
        session.pop('tg_phone_hash', None)
        session.pop('tg_temp_session', None)
        return jsonify({'ok': True, 'message': 'Telegram已连接'})
    except Exception as e:
        return jsonify({'error': str(e)}), 400
    finally:
        loop.close()

@app.route('/api/tg/start', methods=['POST'])
@login_required
def api_tg_start():
    """启动TG监听"""
    ok = start_tg_listener(session['user_id'])
    if ok:
        return jsonify({'ok': True, 'message': '监听已启动'})
    return jsonify({'error': '启动失败，请检查TG配置'}), 400

@app.route('/api/tg/stop', methods=['POST'])
@login_required
def api_tg_stop():
    """停止TG监听"""
    stop_tg_listener(session['user_id'])
    return jsonify({'ok': True})

# ----- 群管理 -----

@app.route('/api/groups', methods=['GET'])
@login_required
def api_groups():
    groups = db_execute(
        """SELECT g.*, u.username,
           (SELECT COUNT(*) FROM trades WHERE group_id=g.id AND status='open') as open_trades,
           CASE WHEN g.total_trades > 0 THEN ROUND(g.win_trades/g.total_trades*100, 1) ELSE 0 END as win_rate,
           ROUND((g.capital - 10000) / 10000 * 100, 2) as roi_pct
           FROM tg_groups g JOIN users u ON g.user_id=u.id
           WHERE g.user_id=%s ORDER BY g.created_at DESC""",
        (session['user_id'],), fetchall=True
    )
    return jsonify(groups or [])

@app.route('/api/groups', methods=['POST'])
@login_required
def api_add_group():
    data = request.json or {}
    name = data.get('name', '').strip()
    username = data.get('username', '').strip().lstrip('@')
    if not name or not username:
        return jsonify({'error': '群名和群用户名不能为空'}), 400

    try:
        gid = db_execute(
            "INSERT INTO tg_groups (user_id, group_name, group_username) VALUES (%s, %s, %s)",
            (session['user_id'], name, username)
        )
        # 重启监听以加入新群
        if session['user_id'] in tg_listeners:
            start_tg_listener(session['user_id'])
        return jsonify({'ok': True, 'id': gid})
    except pymysql.IntegrityError:
        return jsonify({'error': '该群已添加过'}), 409

@app.route('/api/groups/<int:gid>', methods=['DELETE'])
@login_required
def api_delete_group(gid):
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404

    # 关闭所有持仓
    open_trades = db_execute(
        "SELECT * FROM trades WHERE group_id=%s AND status='open'", (gid,), fetchall=True
    )
    for t in (open_trades or []):
        price = get_price(t['symbol'])
        if price:
            close_trade(t, price, 'group_deleted')

    db_execute("DELETE FROM daily_stats WHERE group_id=%s", (gid,))
    db_execute("DELETE FROM trades WHERE group_id=%s", (gid,))
    db_execute("DELETE FROM signals WHERE group_id=%s", (gid,))
    db_execute("DELETE FROM tg_groups WHERE id=%s", (gid,))

    if session['user_id'] in tg_listeners:
        start_tg_listener(session['user_id'])
    return jsonify({'ok': True})

@app.route('/api/groups/<int:gid>/toggle', methods=['POST'])
@login_required
def api_toggle_group(gid):
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404
    new_status = 'paused' if group['status'] == 'active' else 'active'
    db_execute("UPDATE tg_groups SET status=%s WHERE id=%s", (new_status, gid))
    return jsonify({'ok': True, 'status': new_status})

@app.route('/api/groups/<int:gid>/reset', methods=['POST'])
@login_required
def api_reset_group(gid):
    """重置群的模拟交易"""
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404

    db_execute("DELETE FROM daily_stats WHERE group_id=%s", (gid,))
    db_execute("DELETE FROM trades WHERE group_id=%s", (gid,))
    db_execute("DELETE FROM signals WHERE group_id=%s", (gid,))
    db_execute(
        """UPDATE tg_groups SET capital=10000, total_pnl=0,
           total_trades=0, win_trades=0 WHERE id=%s""", (gid,)
    )
    return jsonify({'ok': True})

# ----- 交易数据 -----

@app.route('/api/groups/<int:gid>/trades')
@login_required
def api_group_trades(gid):
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404

    trades = db_execute(
        """SELECT * FROM trades WHERE group_id=%s
           ORDER BY opened_at DESC LIMIT 100""",
        (gid,), fetchall=True
    )
    return jsonify(trades or [])

@app.route('/api/groups/<int:gid>/signals')
@login_required
def api_group_signals(gid):
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404

    signals = db_execute(
        """SELECT * FROM signals WHERE group_id=%s
           ORDER BY created_at DESC LIMIT 100""",
        (gid,), fetchall=True
    )
    return jsonify(signals or [])

# ----- 排行榜 -----

@app.route('/api/leaderboard')
@login_required
def api_leaderboard():
    """所有群的排行榜对比"""
    groups = db_execute(
        """SELECT g.id, g.group_name, g.group_username, g.capital, g.total_pnl,
           g.total_trades, g.win_trades, g.status, g.created_at,
           u.username as owner,
           CASE WHEN g.total_trades > 0 THEN ROUND(g.win_trades/g.total_trades*100, 1) ELSE 0 END as win_rate,
           ROUND((g.capital - 10000) / 10000 * 100, 2) as roi_pct,
           (SELECT COUNT(*) FROM trades WHERE group_id=g.id AND status='open') as open_trades
           FROM tg_groups g JOIN users u ON g.user_id=u.id
           ORDER BY g.capital DESC""",
        fetchall=True
    )
    return jsonify(groups or [])

@app.route('/api/leaderboard/chart')
@login_required
def api_leaderboard_chart():
    """排行榜图表数据 - 各群每日资金曲线"""
    days = int(request.args.get('days', 30))
    groups = db_execute("SELECT id, group_name FROM tg_groups", fetchall=True)
    result = []
    for g in (groups or []):
        stats = db_execute(
            """SELECT stat_date, capital FROM daily_stats
               WHERE group_id=%s AND stat_date >= DATE_SUB(CURDATE(), INTERVAL %s DAY)
               ORDER BY stat_date""",
            (g['id'], days), fetchall=True
        )
        if stats:
            result.append({
                'group_name': g['group_name'],
                'dates': [str(s['stat_date']) for s in stats],
                'capitals': [s['capital'] for s in stats],
            })
    return jsonify(result)

# ----- 手动信号 (测试用) -----

@app.route('/api/groups/<int:gid>/manual-signal', methods=['POST'])
@login_required
def api_manual_signal(gid):
    """手动输入信号文本进行解析和模拟交易"""
    group = db_execute(
        "SELECT * FROM tg_groups WHERE id=%s AND user_id=%s",
        (gid, session['user_id']), fetchone=True
    )
    if not group:
        return jsonify({'error': '群不存在'}), 404

    data = request.json or {}
    text = data.get('text', '').strip()
    if not text:
        return jsonify({'error': '请输入信号文本'}), 400

    signal_id = db_execute(
        "INSERT INTO signals (group_id, raw_message, source) VALUES (%s, %s, 'manual')",
        (gid, text)
    )

    parsed = parse_signal(text)
    if parsed:
        db_execute(
            """UPDATE signals SET symbol=%s, direction=%s, entry_price=%s,
               stop_loss=%s, take_profit=%s, leverage=%s, parsed=1 WHERE id=%s""",
            (parsed['symbol'], parsed['direction'], parsed['entry_price'],
             parsed['stop_loss'], parsed['take_profit'], parsed['leverage'], signal_id)
        )
        # 获取实时价格作为入场价(可选)
        trade_id = open_trade(signal_id, gid, parsed)
        return jsonify({'ok': True, 'parsed': parsed, 'trade_id': trade_id})
    else:
        db_execute("UPDATE signals SET parse_error='无法解析' WHERE id=%s", (signal_id,))
        return jsonify({'ok': False, 'error': '无法解析信号格式', 'raw': text}), 400

# ===== 前端页面 =====

@app.route('/')
def index():
    if 'user_id' not in session:
        return redirect(url_for('login_page'))
    return redirect(url_for('dashboard'))

@app.route('/login')
def login_page():
    return render_template_string(LOGIN_HTML)

@app.route('/dashboard')
@login_required
def dashboard():
    return render_template_string(DASHBOARD_HTML)

# ===== HTML Templates =====

LOGIN_HTML = '''<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Signal Leaderboard - 登录</title>
<style>
* { margin:0; padding:0; box-sizing:border-box; }
body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background:#0a0a1a; color:#e0e0e0; min-height:100vh; display:flex; align-items:center; justify-content:center; }
.login-box { background:#12122a; border:1px solid #2a2a4a; border-radius:16px; padding:40px; width:380px; }
.login-box h1 { text-align:center; font-size:24px; margin-bottom:8px; background:linear-gradient(135deg,#00d4ff,#7b2ff7); -webkit-background-clip:text; -webkit-text-fill-color:transparent; }
.login-box p { text-align:center; color:#888; margin-bottom:24px; font-size:14px; }
.form-group { margin-bottom:16px; }
.form-group label { display:block; font-size:13px; color:#aaa; margin-bottom:6px; }
.form-group input { width:100%; padding:10px 14px; background:#1a1a3a; border:1px solid #333; border-radius:8px; color:#fff; font-size:14px; outline:none; }
.form-group input:focus { border-color:#7b2ff7; }
.btn { width:100%; padding:12px; border:none; border-radius:8px; font-size:15px; font-weight:600; cursor:pointer; margin-top:8px; }
.btn-primary { background:linear-gradient(135deg,#7b2ff7,#00d4ff); color:#fff; }
.btn-secondary { background:#1a1a3a; color:#aaa; border:1px solid #333; }
.btn:hover { opacity:0.9; }
.tabs { display:flex; margin-bottom:24px; border-bottom:1px solid #333; }
.tab { flex:1; text-align:center; padding:10px; cursor:pointer; color:#888; border-bottom:2px solid transparent; }
.tab.active { color:#00d4ff; border-bottom-color:#00d4ff; }
.msg { text-align:center; margin-top:12px; font-size:13px; }
.msg.error { color:#ff4757; }
.msg.ok { color:#2ed573; }
</style>
</head>
<body>
<div class="login-box">
    <h1>📊 Signal Leaderboard</h1>
    <p>Telegram信号群排行榜</p>
    <div class="tabs">
        <div class="tab active" onclick="switchTab('login')">登录</div>
        <div class="tab" onclick="switchTab('register')">注册</div>
    </div>
    <div id="login-form">
        <div class="form-group"><label>用户名</label><input id="l-user" placeholder="username"></div>
        <div class="form-group"><label>密码</label><input id="l-pass" type="password" placeholder="password"></div>
        <button class="btn btn-primary" onclick="doLogin()">登 录</button>
    </div>
    <div id="register-form" style="display:none">
        <div class="form-group"><label>用户名</label><input id="r-user" placeholder="username"></div>
        <div class="form-group"><label>密码 (至少6位)</label><input id="r-pass" type="password" placeholder="password"></div>
        <button class="btn btn-primary" onclick="doRegister()">注 册</button>
    </div>
    <div id="msg" class="msg"></div>
</div>
<script>
function switchTab(t){
    document.querySelectorAll('.tab').forEach((el,i)=>el.classList.toggle('active',i==(t=='login'?0:1)));
    document.getElementById('login-form').style.display=t=='login'?'':'none';
    document.getElementById('register-form').style.display=t=='register'?'':'none';
    document.getElementById('msg').textContent='';
}
async function doLogin(){
    const r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({username:document.getElementById('l-user').value,password:document.getElementById('l-pass').value})});
    const d=await r.json();
    if(d.ok) location.href='/dashboard'; else showMsg(d.error,true);
}
async function doRegister(){
    const r=await fetch('/api/register',{method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({username:document.getElementById('r-user').value,password:document.getElementById('r-pass').value})});
    const d=await r.json();
    if(d.ok) location.href='/dashboard'; else showMsg(d.error,true);
}
function showMsg(t,err){const el=document.getElementById('msg');el.textContent=t;el.className='msg '+(err?'error':'ok');}
document.querySelectorAll('input').forEach(el=>el.addEventListener('keydown',e=>{if(e.key=='Enter'){
    document.getElementById('login-form').style.display!='none'?doLogin():doRegister();}}));
</script>
</body></html>'''

DASHBOARD_HTML = '''<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Signal Leaderboard</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
<style>
* { margin:0; padding:0; box-sizing:border-box; }
body { font-family: -apple-system, BlinkMacSystemFont, sans-serif; background:#0a0a1a; color:#e0e0e0; }
.topbar { background:#12122a; border-bottom:1px solid #2a2a4a; padding:12px 24px; display:flex; align-items:center; justify-content:space-between; }
.topbar h1 { font-size:18px; background:linear-gradient(135deg,#00d4ff,#7b2ff7); -webkit-background-clip:text; -webkit-text-fill-color:transparent; }
.topbar .right { display:flex; align-items:center; gap:12px; }
.topbar .user { color:#aaa; font-size:13px; }
.topbar .btn-sm { padding:6px 14px; font-size:12px; border:1px solid #333; background:#1a1a3a; color:#aaa; border-radius:6px; cursor:pointer; }
.topbar .btn-sm:hover { border-color:#7b2ff7; color:#fff; }
.container { max-width:1200px; margin:0 auto; padding:20px; }
.tabs { display:flex; gap:4px; margin-bottom:20px; }
.tab { padding:8px 20px; border-radius:8px; cursor:pointer; font-size:14px; color:#888; background:#12122a; border:1px solid #2a2a4a; }
.tab.active { color:#00d4ff; border-color:#00d4ff; background:#1a1a3a; }
.card { background:#12122a; border:1px solid #2a2a4a; border-radius:12px; padding:20px; margin-bottom:16px; }
.card h2 { font-size:16px; margin-bottom:16px; color:#fff; }
.stats-row { display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; margin-bottom:20px; }
.stat-card { background:#1a1a3a; border-radius:10px; padding:16px; text-align:center; }
.stat-card .val { font-size:22px; font-weight:700; margin-bottom:4px; }
.stat-card .label { font-size:12px; color:#888; }
.green { color:#2ed573; } .red { color:#ff4757; } .blue { color:#00d4ff; } .purple { color:#7b2ff7; }
table { width:100%; border-collapse:collapse; font-size:13px; }
th { text-align:left; padding:10px 12px; color:#888; border-bottom:1px solid #2a2a4a; font-weight:500; }
td { padding:10px 12px; border-bottom:1px solid #1a1a3a; }
tr:hover { background:#1a1a3a; }
.badge { display:inline-block; padding:2px 8px; border-radius:4px; font-size:11px; font-weight:600; }
.badge-green { background:#2ed57320; color:#2ed573; }
.badge-red { background:#ff475720; color:#ff4757; }
.badge-blue { background:#00d4ff20; color:#00d4ff; }
.badge-gray { background:#88888820; color:#888; }
.btn { padding:8px 16px; border:none; border-radius:8px; font-size:13px; cursor:pointer; font-weight:600; }
.btn-primary { background:linear-gradient(135deg,#7b2ff7,#00d4ff); color:#fff; }
.btn-danger { background:#ff4757; color:#fff; }
.btn-outline { background:transparent; border:1px solid #333; color:#aaa; }
.btn:hover { opacity:0.85; }
.form-row { display:flex; gap:10px; margin-bottom:12px; align-items:flex-end; }
.form-group { flex:1; }
.form-group label { display:block; font-size:12px; color:#888; margin-bottom:4px; }
.form-group input { width:100%; padding:8px 12px; background:#1a1a3a; border:1px solid #333; border-radius:6px; color:#fff; font-size:13px; }
.form-group input:focus { border-color:#7b2ff7; outline:none; }
.modal-overlay { display:none; position:fixed; top:0; left:0; right:0; bottom:0; background:rgba(0,0,0,0.6); z-index:100; align-items:center; justify-content:center; }
.modal-overlay.show { display:flex; }
.modal { background:#12122a; border:1px solid #2a2a4a; border-radius:16px; padding:24px; width:480px; max-width:90vw; max-height:80vh; overflow-y:auto; }
.modal h3 { margin-bottom:16px; }
.rank-num { display:inline-flex; align-items:center; justify-content:center; width:28px; height:28px; border-radius:50%; font-weight:700; font-size:13px; }
.rank-1 { background:linear-gradient(135deg,#ffd700,#ffaa00); color:#000; }
.rank-2 { background:linear-gradient(135deg,#c0c0c0,#a0a0a0); color:#000; }
.rank-3 { background:linear-gradient(135deg,#cd7f32,#a0622e); color:#fff; }
.rank-n { background:#2a2a4a; color:#888; }
.chart-container { position:relative; height:300px; margin-top:16px; }
.empty { text-align:center; padding:40px; color:#555; }
.toast { position:fixed; top:20px; right:20px; padding:12px 20px; border-radius:8px; font-size:13px; z-index:200; animation:slideIn .3s; }
.toast-ok { background:#2ed573; color:#000; }
.toast-err { background:#ff4757; color:#fff; }
@keyframes slideIn { from{transform:translateX(100px);opacity:0} to{transform:translateX(0);opacity:1} }
</style>
</head>
<body>
<div class="topbar">
    <h1>📊 Signal Leaderboard</h1>
    <div class="right">
        <span class="user" id="topbar-user"></span>
        <button class="btn-sm" onclick="showTgConfig()">⚙️ Telegram</button>
        <button class="btn-sm" onclick="doLogout()">退出</button>
    </div>
</div>
<div class="container">
    <div class="tabs">
        <div class="tab active" data-tab="my-groups" onclick="switchTab('my-groups')">我的信号群</div>
        <div class="tab" data-tab="leaderboard" onclick="switchTab('leaderboard')">🏆 排行榜</div>
    </div>

    <!-- 我的信号群 -->
    <div id="page-my-groups">
        <div class="card">
            <h2>添加信号群</h2>
            <div class="form-row">
                <div class="form-group"><label>群名称</label><input id="add-name" placeholder="例: VIP信号群"></div>
                <div class="form-group"><label>群用户名 (@)</label><input id="add-username" placeholder="例: crypto_signals"></div>
                <button class="btn btn-primary" onclick="addGroup()" style="height:38px;margin-top:auto">添加</button>
            </div>
        </div>
        <div id="groups-list"></div>
    </div>

    <!-- 排行榜 -->
    <div id="page-leaderboard" style="display:none">
        <div class="card">
            <h2>🏆 信号群排行榜</h2>
            <p style="color:#888;font-size:13px;margin-bottom:16px">所有用户的信号群表现对比</p>
            <div id="leaderboard-table"></div>
        </div>
        <div class="card">
            <h2>📈 资金曲线对比</h2>
            <div class="chart-container"><canvas id="chart-equity"></canvas></div>
        </div>
    </div>
</div>

<!-- TG配置弹窗 -->
<div class="modal-overlay" id="modal-tg">
<div class="modal">
    <h3>⚙️ Telegram配置</h3>
    <p style="color:#888;font-size:12px;margin-bottom:16px">从 <a href="https://my.telegram.org" target="_blank" style="color:#00d4ff">my.telegram.org</a> 获取API ID和Hash</p>
    <div id="tg-status" style="margin-bottom:12px"></div>
    <div class="form-group" style="margin-bottom:10px"><label>API ID</label><input id="tg-api-id" placeholder="12345678"></div>
    <div class="form-group" style="margin-bottom:10px"><label>API Hash</label><input id="tg-api-hash" placeholder="abc123..."></div>
    <div class="form-group" style="margin-bottom:10px"><label>手机号</label><input id="tg-phone" placeholder="+8613800138000"></div>
    <div style="display:flex;gap:8px;margin-bottom:12px">
        <button class="btn btn-primary" onclick="saveTgConfig()">保存配置</button>
        <button class="btn btn-outline" onclick="sendTgCode()">发送验证码</button>
    </div>
    <div class="form-row" id="tg-verify-row" style="display:none">
        <div class="form-group"><label>验证码</label><input id="tg-code" placeholder="12345"></div>
        <div class="form-group"><label>2FA密码(可选)</label><input id="tg-2fa" type="password" placeholder="如有"></div>
        <button class="btn btn-primary" onclick="verifyTg()" style="height:38px;margin-top:auto">验证</button>
    </div>
    <div style="display:flex;gap:8px;margin-top:12px">
        <button class="btn btn-outline" onclick="startTgListener()">▶ 启动监听</button>
        <button class="btn btn-outline" onclick="stopTgListener()">⏹ 停止监听</button>
        <button class="btn btn-outline" onclick="closeTgModal()" style="margin-left:auto">关闭</button>
    </div>
</div>
</div>

<!-- 群详情弹窗 -->
<div class="modal-overlay" id="modal-detail">
<div class="modal" style="width:700px">
    <div style="display:flex;justify-content:space-between;align-items:center">
        <h3 id="detail-title">群详情</h3>
        <button class="btn btn-outline" onclick="closeDetail()">✕</button>
    </div>
    <div class="stats-row" id="detail-stats" style="margin-top:12px"></div>
    <!-- 手动信号 -->
    <div class="card" style="margin-top:12px;background:#1a1a3a">
        <h2 style="font-size:14px">手动输入信号 (测试)</h2>
        <div class="form-row">
            <div class="form-group" style="flex:3"><input id="manual-text" placeholder="BTC LONG 65000 SL 63000 TP 68000"></div>
            <button class="btn btn-primary" onclick="sendManualSignal()" style="height:38px">发送</button>
        </div>
        <div id="manual-result" style="font-size:12px;margin-top:8px"></div>
    </div>
    <div style="margin-top:16px">
        <div class="tabs" style="margin-bottom:12px">
            <div class="tab active" onclick="switchDetailTab('trades')">交易记录</div>
            <div class="tab" onclick="switchDetailTab('signals')">信号记录</div>
        </div>
        <div id="detail-trades"></div>
        <div id="detail-signals" style="display:none"></div>
    </div>
</div>
</div>

<script>
let currentGroupId = null;
let equityChart = null;

// === Utils ===
async function api(url, opts={}){
    if(opts.body && typeof opts.body==='object'){opts.body=JSON.stringify(opts.body);opts.headers={...opts.headers,'Content-Type':'application/json'};}
    const r = await fetch(url, opts);
    const d = await r.json();
    if(r.status===401 && !url.includes('login')) location.href='/login';
    return d;
}
function toast(msg, ok=true){
    const el=document.createElement('div');el.className='toast '+(ok?'toast-ok':'toast-err');el.textContent=msg;
    document.body.appendChild(el);setTimeout(()=>el.remove(),3000);
}
function pnlColor(v){ return v>0?'green':v<0?'red':''; }
function fmt(v,d=2){ return v!=null?Number(v).toFixed(d):'-'; }
function fmtTime(t){ return t?t.replace('T',' ').slice(0,19):'-'; }

// === Tabs ===
function switchTab(t){
    document.querySelectorAll('.tabs .tab').forEach(el=>el.classList.toggle('active',el.dataset.tab===t));
    document.getElementById('page-my-groups').style.display=t==='my-groups'?'':'none';
    document.getElementById('page-leaderboard').style.display=t==='leaderboard'?'':'none';
    if(t==='leaderboard') loadLeaderboard();
}

// === Auth ===
async function loadUser(){
    const d=await api('/api/me');
    document.getElementById('topbar-user').textContent=d.username+(d.tg_connected?' ✅':'');
}
async function doLogout(){ await api('/api/logout',{method:'POST'}); location.href='/login'; }

// === Groups ===
async function loadGroups(){
    const groups=await api('/api/groups');
    const el=document.getElementById('groups-list');
    if(!groups.length){ el.innerHTML='<div class="empty">还没有添加信号群，请在上方添加</div>'; return; }
    el.innerHTML=groups.map(g=>`
        <div class="card" style="cursor:pointer" onclick="showDetail(${g.id})">
            <div style="display:flex;justify-content:space-between;align-items:center">
                <div>
                    <strong>${g.group_name}</strong>
                    <span style="color:#888;font-size:12px;margin-left:8px">@${g.group_username}</span>
                    <span class="badge ${g.status==='active'?'badge-green':'badge-gray'}" style="margin-left:8px">${g.status}</span>
                </div>
                <div style="display:flex;gap:8px;align-items:center" onclick="event.stopPropagation()">
                    <button class="btn-sm" onclick="toggleGroup(${g.id})">${g.status==='active'?'⏸':'▶'}</button>
                    <button class="btn-sm" onclick="resetGroup(${g.id})">🔄</button>
                    <button class="btn-sm" style="color:#ff4757" onclick="deleteGroup(${g.id})">🗑</button>
                </div>
            </div>
            <div class="stats-row" style="margin-top:12px;margin-bottom:0">
                <div class="stat-card"><div class="val blue">$${fmt(g.capital)}</div><div class="label">当前资金</div></div>
                <div class="stat-card"><div class="val ${pnlColor(g.total_pnl)}">$${fmt(g.total_pnl)}</div><div class="label">总盈亏</div></div>
                <div class="stat-card"><div class="val ${pnlColor(g.roi_pct)}">${fmt(g.roi_pct)}%</div><div class="label">收益率</div></div>
                <div class="stat-card"><div class="val">${g.total_trades}</div><div class="label">总交易 (胜率 ${g.win_rate}%)</div></div>
                <div class="stat-card"><div class="val purple">${g.open_trades||0}</div><div class="label">持仓中</div></div>
            </div>
        </div>
    `).join('');
}
async function addGroup(){
    const name=document.getElementById('add-name').value.trim();
    const username=document.getElementById('add-username').value.trim().replace('@','');
    if(!name||!username){toast('请填写完整',false);return;}
    const d=await api('/api/groups',{method:'POST',body:{name,username}});
    if(d.ok){toast('添加成功');document.getElementById('add-name').value='';document.getElementById('add-username').value='';loadGroups();}
    else toast(d.error,false);
}
async function deleteGroup(id){if(!confirm('确定删除？所有交易记录将被清除'))return;const d=await api(`/api/groups/${id}`,{method:'DELETE'});if(d.ok){toast('已删除');loadGroups();}else toast(d.error,false);}
async function toggleGroup(id){const d=await api(`/api/groups/${id}/toggle`,{method:'POST'});if(d.ok){toast('状态已切换');loadGroups();}else toast(d.error,false);}
async function resetGroup(id){if(!confirm('确定重置？将清除所有交易数据并重置为$10,000'))return;const d=await api(`/api/groups/${id}/reset`,{method:'POST'});if(d.ok){toast('已重置');loadGroups();}else toast(d.error,false);}

// === Group Detail ===
async function showDetail(gid){
    currentGroupId=gid;
    document.getElementById('modal-detail').classList.add('show');
    const groups=await api('/api/groups');
    const g=groups.find(x=>x.id===gid);
    if(!g)return;
    document.getElementById('detail-title').textContent=g.group_name+' @'+g.group_username;
    document.getElementById('detail-stats').innerHTML=`
        <div class="stat-card"><div class="val blue">$${fmt(g.capital)}</div><div class="label">资金</div></div>
        <div class="stat-card"><div class="val ${pnlColor(g.total_pnl)}">$${fmt(g.total_pnl)}</div><div class="label">盈亏</div></div>
        <div class="stat-card"><div class="val">${g.total_trades}</div><div class="label">交易数</div></div>
        <div class="stat-card"><div class="val">${g.win_rate}%</div><div class="label">胜率</div></div>
    `;
    loadDetailTrades(gid);
}
function closeDetail(){document.getElementById('modal-detail').classList.remove('show');currentGroupId=null;}

async function loadDetailTrades(gid){
    const trades=await api(`/api/groups/${gid}/trades`);
    document.getElementById('detail-trades').innerHTML=trades.length?`<table>
        <tr><th>币种</th><th>方向</th><th>入场价</th><th>当前/出场</th><th>杠杆</th><th>盈亏</th><th>状态</th><th>时间</th></tr>
        ${trades.map(t=>`<tr>
            <td>${t.symbol}</td>
            <td><span class="badge ${t.direction==='LONG'?'badge-green':'badge-red'}">${t.direction}</span></td>
            <td>${fmt(t.entry_price,4)}</td>
            <td>${fmt(t.exit_price||t.current_price,4)}</td>
            <td>${t.leverage}x</td>
            <td class="${pnlColor(t.pnl)}">${fmt(t.pnl)} (${fmt(t.pnl_pct,1)}%)</td>
            <td><span class="badge ${t.status==='open'?'badge-blue':t.pnl>0?'badge-green':'badge-red'}">${t.status}${t.close_reason?' / '+t.close_reason:''}</span></td>
            <td style="font-size:11px">${fmtTime(t.opened_at)}</td>
        </tr>`).join('')}
    </table>`:'<div class="empty">暂无交易记录</div>';
}

async function loadDetailSignals(gid){
    const signals=await api(`/api/groups/${gid}/signals`);
    document.getElementById('detail-signals').innerHTML=signals.length?`<table>
        <tr><th>时间</th><th>币种</th><th>方向</th><th>入场</th><th>止损</th><th>止盈</th><th>解析</th></tr>
        ${signals.map(s=>`<tr>
            <td style="font-size:11px">${fmtTime(s.created_at)}</td>
            <td>${s.symbol||'-'}</td>
            <td>${s.direction?`<span class="badge ${s.direction==='LONG'?'badge-green':'badge-red'}">${s.direction}</span>`:'-'}</td>
            <td>${fmt(s.entry_price,4)}</td><td>${fmt(s.stop_loss,4)}</td><td>${fmt(s.take_profit,4)}</td>
            <td>${s.parsed?'<span class="badge badge-green">✓</span>':'<span class="badge badge-red">✗</span>'}</td>
        </tr>`).join('')}
    </table>`:'<div class="empty">暂无信号</div>';
}

function switchDetailTab(t){
    document.querySelectorAll('#modal-detail .tabs .tab').forEach((el,i)=>el.classList.toggle('active',i===(t==='trades'?0:1)));
    document.getElementById('detail-trades').style.display=t==='trades'?'':'none';
    document.getElementById('detail-signals').style.display=t==='signals'?'':'none';
    if(t==='signals'&&currentGroupId) loadDetailSignals(currentGroupId);
}

async function sendManualSignal(){
    const text=document.getElementById('manual-text').value.trim();
    if(!text||!currentGroupId){toast('请输入信号',false);return;}
    const d=await api(`/api/groups/${currentGroupId}/manual-signal`,{method:'POST',body:{text}});
    const el=document.getElementById('manual-result');
    if(d.ok){
        el.innerHTML=`<span class="green">✓ 解析成功: ${d.parsed.direction} ${d.parsed.symbol} @ ${d.parsed.entry_price}</span>`;
        loadDetailTrades(currentGroupId); loadGroups();
    } else {
        el.innerHTML=`<span class="red">✗ ${d.error}</span>`;
    }
}

// === Leaderboard ===
async function loadLeaderboard(){
    const groups=await api('/api/leaderboard');
    const el=document.getElementById('leaderboard-table');
    if(!groups.length){ el.innerHTML='<div class="empty">暂无数据</div>'; return; }
    el.innerHTML=`<table>
        <tr><th>#</th><th>信号群</th><th>所有者</th><th>资金</th><th>总盈亏</th><th>收益率</th><th>交易数</th><th>胜率</th><th>持仓</th><th>状态</th></tr>
        ${groups.map((g,i)=>`<tr>
            <td><span class="rank-num ${i<3?'rank-'+(i+1):'rank-n'}">${i+1}</span></td>
            <td><strong>${g.group_name}</strong><br><span style="color:#888;font-size:11px">@${g.group_username}</span></td>
            <td>${g.owner}</td>
            <td class="${pnlColor(g.capital-10000)}">$${fmt(g.capital)}</td>
            <td class="${pnlColor(g.total_pnl)}">$${fmt(g.total_pnl)}</td>
            <td class="${pnlColor(g.roi_pct)}">${fmt(g.roi_pct)}%</td>
            <td>${g.total_trades}</td>
            <td>${g.win_rate}%</td>
            <td>${g.open_trades||0}</td>
            <td><span class="badge ${g.status==='active'?'badge-green':'badge-gray'}">${g.status}</span></td>
        </tr>`).join('')}
    </table>`;
    loadEquityChart();
}

async function loadEquityChart(){
    const data=await api('/api/leaderboard/chart?days=30');
    const ctx=document.getElementById('chart-equity').getContext('2d');
    if(equityChart) equityChart.destroy();
    if(!data.length){ return; }
    const colors=['#00d4ff','#7b2ff7','#2ed573','#ff4757','#ffa502','#ff6b81','#70a1ff','#a29bfe'];
    equityChart=new Chart(ctx,{
        type:'line',
        data:{
            labels:data[0].dates,
            datasets:data.map((d,i)=>({
                label:d.group_name,
                data:d.capitals,
                borderColor:colors[i%colors.length],
                backgroundColor:colors[i%colors.length]+'20',
                fill:false, tension:0.3, pointRadius:2, borderWidth:2,
            }))
        },
        options:{
            responsive:true, maintainAspectRatio:false,
            plugins:{legend:{labels:{color:'#aaa'}}},
            scales:{
                x:{ticks:{color:'#888'},grid:{color:'#1a1a3a'}},
                y:{ticks:{color:'#888',callback:v=>'$'+v.toLocaleString()},grid:{color:'#1a1a3a'}}
            }
        }
    });
}

// === TG Config ===
function showTgConfig(){document.getElementById('modal-tg').classList.add('show');loadTgStatus();}
function closeTgModal(){document.getElementById('modal-tg').classList.remove('show');}
async function loadTgStatus(){
    const d=await api('/api/me');
    const el=document.getElementById('tg-status');
    el.innerHTML=d.tg_connected?'<span class="badge badge-green">✅ Telegram已连接</span>':'<span class="badge badge-gray">未连接</span>';
    if(d.has_tg_config){
        // 不回显敏感信息，只提示已配置
        document.getElementById('tg-phone').value=d.tg_phone||'';
    }
}
async function saveTgConfig(){
    const d=await api('/api/tg/config',{method:'POST',body:{
        api_id:document.getElementById('tg-api-id').value,
        api_hash:document.getElementById('tg-api-hash').value,
        phone:document.getElementById('tg-phone').value
    }});
    if(d.ok) toast('TG配置已保存'); else toast(d.error,false);
}
async function sendTgCode(){
    const d=await api('/api/tg/send-code',{method:'POST'});
    if(d.ok){toast('验证码已发送');document.getElementById('tg-verify-row').style.display='flex';}
    else toast(d.error,false);
}
async function verifyTg(){
    const d=await api('/api/tg/verify',{method:'POST',body:{
        code:document.getElementById('tg-code').value,
        password:document.getElementById('tg-2fa').value
    }});
    if(d.ok){toast('Telegram已连接');loadTgStatus();loadUser();}else toast(d.error,false);
}
async function startTgListener(){const d=await api('/api/tg/start',{method:'POST'});toast(d.ok?'监听已启动':d.error,!!d.ok);}
async function stopTgListener(){const d=await api('/api/tg/stop',{method:'POST'});toast(d.ok?'监听已停止':d.error,!!d.ok);}

// === Init ===
loadUser(); loadGroups();
// 自动刷新
setInterval(()=>{if(document.getElementById('page-my-groups').style.display!=='none')loadGroups();},30000);
</script>
</body></html>'''

# ===== Startup =====

if __name__ == '__main__':
    init_db()
    # 启动价格监控线程
    monitor_thread = threading.Thread(target=price_monitor_loop, daemon=True)
    monitor_thread.start()
    log.info(f"Signal Leaderboard starting on port {PORT}")

    # 恢复所有已连接用户的TG监听
    try:
        users = db_execute("SELECT id FROM users WHERE tg_connected=1", fetchall=True)
        for u in (users or []):
            try:
                start_tg_listener(u['id'])
            except Exception as e:
                log.error(f"恢复User#{u['id']}监听失败: {e}")
    except Exception:
        pass

    app.run(host='0.0.0.0', port=PORT, debug=False)
