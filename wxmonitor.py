import argparse
import csv
import datetime as dt
import hashlib
import html
import json
import re
import sqlite3
import sys
import urllib.parse
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
DOWNLOAD_DIR = DATA_DIR / "downloads"
DB_PATH = DATA_DIR / "wxmonitor.sqlite"
ENV_PATH = ROOT / "env.local"
DEEPSEEK_API_URL = "https://api.deepseek.com/chat/completions"
DEFAULT_MONITOR_OBJECT = "第3种人"
DEFAULT_MONITOR_SCOPE = "公众号"
SCOPE_LABELS = {
    "公众号": {
        "item": "文章",
        "title": "标题",
        "primary": "阅读人数",
        "shares": "分享人数",
        "follows": "阅读后关注人数",
        "delivery_rate": "送达阅读率",
        "completion_rate": "阅读完成率",
    },
    "视频号": {
        "item": "视频",
        "title": "视频描述",
        "primary": "播放量",
        "shares": "分享量",
        "follows": "关注量",
        "delivery_rate": "推荐",
        "completion_rate": "完播率",
    },
}

DATE_KEYS = ("日期", "统计时间", "发表时间", "群发时间", "发布时间", "date", "ref_date")
TITLE_KEYS = ("标题", "图文标题", "文章标题", "内容标题", "视频描述", "msg_title", "title")
URL_KEYS = ("内容url", "内容URL", "内容链接", "原文链接", "链接", "视频ID", "url", "link", "content_url")

CORE_METRICS = [
    ("readers", "阅读人数", ("阅读人数", "阅读用户数", "阅读人次", "播放量")),
    ("shares", "分享人数", ("分享人数", "分享用户数", "分享人次", "分享量", "转发聊天和朋友圈")),
    ("follows", "阅读后关注人数", ("阅读后关注人数", "关注人数", "新增关注人数", "关注量")),
    ("delivery_read_rate", "送达阅读率", ("送达阅读率", "送达完成率", "送达转化率", "推荐")),
    ("completion_rate", "阅读完成率", ("阅读完成率", "完成阅读率", "读完率", "完播率")),
]


def ensure_dirs():
    DATA_DIR.mkdir(exist_ok=True)
    DOWNLOAD_DIR.mkdir(exist_ok=True)


def connect(db_path=DB_PATH):
    ensure_dirs()
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    return conn


def init_db(conn):
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;

        CREATE TABLE IF NOT EXISTS import_batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            monitor_object TEXT NOT NULL DEFAULT '第3种人',
            monitor_scope TEXT NOT NULL DEFAULT '公众号',
            source TEXT NOT NULL,
            source_hash TEXT NOT NULL,
            imported_at TEXT NOT NULL,
            row_count INTEGER NOT NULL DEFAULT 0,
            inserted_articles INTEGER NOT NULL DEFAULT 0,
            updated_articles INTEGER NOT NULL DEFAULT 0,
            note TEXT
        );

        CREATE TABLE IF NOT EXISTS articles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            monitor_object TEXT NOT NULL DEFAULT '第3种人',
            monitor_scope TEXT NOT NULL DEFAULT '公众号',
            content_url TEXT NOT NULL UNIQUE,
            title TEXT,
            publish_date TEXT,
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS article_metrics_current (
            article_id INTEGER PRIMARY KEY,
            batch_id INTEGER NOT NULL,
            monitor_object TEXT NOT NULL DEFAULT '第3种人',
            monitor_scope TEXT NOT NULL DEFAULT '公众号',
            stat_date TEXT,
            title TEXT,
            readers REAL,
            shares REAL,
            follows REAL,
            delivery_read_rate REAL,
            completion_rate REAL,
            raw_json TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(article_id) REFERENCES articles(id),
            FOREIGN KEY(batch_id) REFERENCES import_batches(id)
        );

        CREATE TABLE IF NOT EXISTS article_metric_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER NOT NULL,
            article_id INTEGER NOT NULL,
            monitor_object TEXT NOT NULL DEFAULT '第3种人',
            monitor_scope TEXT NOT NULL DEFAULT '公众号',
            imported_at TEXT NOT NULL,
            stat_date TEXT,
            title TEXT,
            readers REAL,
            shares REAL,
            follows REAL,
            delivery_read_rate REAL,
            completion_rate REAL,
            raw_json TEXT NOT NULL,
            UNIQUE(batch_id, article_id),
            FOREIGN KEY(batch_id) REFERENCES import_batches(id),
            FOREIGN KEY(article_id) REFERENCES articles(id)
        );

        CREATE TABLE IF NOT EXISTS ai_analyses (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER NOT NULL,
            monitor_object TEXT NOT NULL DEFAULT '第3种人',
            monitor_scope TEXT NOT NULL DEFAULT '公众号',
            start_date TEXT,
            end_date TEXT,
            model TEXT NOT NULL,
            article_count INTEGER NOT NULL,
            analysis TEXT NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY(batch_id) REFERENCES import_batches(id)
        );

        CREATE INDEX IF NOT EXISTS idx_articles_title ON articles(title);
        CREATE INDEX IF NOT EXISTS idx_current_readers ON article_metrics_current(readers);
        CREATE INDEX IF NOT EXISTS idx_snapshot_article ON article_metric_snapshots(article_id);
        CREATE INDEX IF NOT EXISTS idx_snapshot_imported ON article_metric_snapshots(imported_at);
        CREATE INDEX IF NOT EXISTS idx_ai_analyses_created ON ai_analyses(created_at);
        """
    )
    ensure_column(conn, "import_batches", "monitor_object", "TEXT NOT NULL DEFAULT '第3种人'")
    ensure_column(conn, "import_batches", "monitor_scope", "TEXT NOT NULL DEFAULT '公众号'")
    ensure_column(conn, "articles", "monitor_object", "TEXT NOT NULL DEFAULT '第3种人'")
    ensure_column(conn, "articles", "monitor_scope", "TEXT NOT NULL DEFAULT '公众号'")
    ensure_column(conn, "article_metrics_current", "monitor_object", "TEXT NOT NULL DEFAULT '第3种人'")
    ensure_column(conn, "article_metrics_current", "monitor_scope", "TEXT NOT NULL DEFAULT '公众号'")
    ensure_column(conn, "article_metric_snapshots", "monitor_object", "TEXT NOT NULL DEFAULT '第3种人'")
    ensure_column(conn, "article_metric_snapshots", "monitor_scope", "TEXT NOT NULL DEFAULT '公众号'")
    ensure_column(conn, "ai_analyses", "monitor_object", "TEXT NOT NULL DEFAULT '第3种人'")
    ensure_column(conn, "ai_analyses", "monitor_scope", "TEXT NOT NULL DEFAULT '公众号'")
    ensure_column(conn, "ai_analyses", "start_date", "TEXT")
    ensure_column(conn, "ai_analyses", "end_date", "TEXT")
    conn.executescript(
        """
        CREATE INDEX IF NOT EXISTS idx_articles_object_scope ON articles(monitor_object, monitor_scope);
        CREATE INDEX IF NOT EXISTS idx_batches_object_scope ON import_batches(monitor_object, monitor_scope);
        CREATE INDEX IF NOT EXISTS idx_current_object_scope ON article_metrics_current(monitor_object, monitor_scope);
        CREATE INDEX IF NOT EXISTS idx_snapshot_object_scope ON article_metric_snapshots(monitor_object, monitor_scope);
        CREATE INDEX IF NOT EXISTS idx_ai_object_scope ON ai_analyses(monitor_object, monitor_scope);
        """
    )
    conn.commit()


def ensure_column(conn, table, column, definition):
    existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def decode_file(path):
    data = Path(path).read_bytes()
    for enc in ("utf-8-sig", "gb18030", "utf-16", "utf-8"):
        try:
            return data.decode(enc), enc, data
        except UnicodeDecodeError:
            pass
    return data.decode("utf-8", errors="replace"), "utf-8-replace", data


def read_csv(path):
    text, encoding, raw = decode_file(path)
    lines = [line for line in text.splitlines() if line.strip()]
    header_index = 0
    for index, line in enumerate(lines):
        normalized = line.replace(" ", "")
        if any(key in normalized for key in URL_KEYS) and any(metric[1] in normalized for metric in CORE_METRICS):
            header_index = index
            break
    text = "\n".join(lines[header_index:])
    try:
        dialect = csv.Sniffer().sniff(text[:4096], delimiters=",\t;")
    except csv.Error:
        dialect = csv.excel
    rows = list(csv.DictReader(text.splitlines(), dialect=dialect))
    clean_rows = [{(k or "").strip(): (v or "").strip() for k, v in row.items() if k} for row in rows]
    return clean_rows, encoding, hashlib.sha256(raw).hexdigest()


def first_value(row, candidates):
    lowered = {k.lower().replace(" ", ""): k for k in row}
    for key in candidates:
        actual = lowered.get(key.lower().replace(" ", ""))
        if actual and row[actual]:
            return row[actual]
    for key, value in row.items():
        normalized_key = key.lower().replace(" ", "")
        if value and any(candidate.lower().replace(" ", "") in normalized_key for candidate in candidates):
            return value
    return ""


def normalize_date(value):
    value = str(value or "").strip()
    if not value:
        return None
    value = value.replace("/", "-").replace(".", "-")
    match = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", value)
    if match:
        y, m, d = match.groups()
        return f"{int(y):04d}-{int(m):02d}-{int(d):02d}"
    match = re.search(r"(\d{4})(\d{2})(\d{2})", value)
    if match:
        y, m, d = match.groups()
        return f"{y}-{m}-{d}"
    return value


def parse_number(value):
    raw = str(value or "").strip()
    if not raw or raw in ("-", "--", "—"):
        return None
    negative = raw.startswith("(") and raw.endswith(")")
    cleaned = raw.strip("()%").replace(",", "").replace("，", "").replace("+", "")
    cleaned = re.sub(r"[^\d.\-]", "", cleaned)
    if cleaned in ("", "-", "."):
        return None
    try:
        number = float(cleaned)
    except ValueError:
        return None
    return -number if negative else number


def parse_metric_value(row, candidates, is_rate=False):
    raw = first_value(row, candidates)
    parsed = parse_number(raw)
    if parsed is None:
        return None
    if is_rate and "%" not in str(raw) and abs(parsed) <= 1:
        return parsed * 100
    return parsed


def stable_fallback_url(row, title, stat_date):
    payload = json.dumps(row, ensure_ascii=False, sort_keys=True)
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return f"missing-url:{stat_date or 'unknown'}:{title or 'untitled'}:{digest}"


def extract_metrics(row):
    values = {}
    for field, _label, candidates in CORE_METRICS:
        values[field] = parse_metric_value(row, candidates, is_rate=field.endswith("_rate"))
    return values


def detect_scope(rows):
    keys = set()
    for row in rows[:5]:
        keys.update(row.keys())
    normalized = {key.lower().replace(" ", "") for key in keys}
    if {"视频id", "播放量"} & normalized or {"完播率", "平均播放时长"} & normalized:
        return "视频号"
    return DEFAULT_MONITOR_SCOPE


def upsert_rows(conn, rows, source, source_hash, note="", monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=None):
    init_db(conn)
    monitor_object = monitor_object or DEFAULT_MONITOR_OBJECT
    monitor_scope = monitor_scope or detect_scope(rows)
    imported_at = dt.datetime.now().isoformat(timespec="seconds")
    cur = conn.execute(
        """
        INSERT INTO import_batches(monitor_object, monitor_scope, source, source_hash, imported_at, row_count, note)
        VALUES(?,?,?,?,?,?,?)
        """,
        (monitor_object, monitor_scope, source, source_hash, imported_at, len(rows), note),
    )
    batch_id = cur.lastrowid
    inserted = 0
    updated = 0
    missing_url = 0
    skipped_rows = 0

    for row in rows:
        title = first_value(row, TITLE_KEYS) or None
        stat_date = normalize_date(first_value(row, DATE_KEYS))
        content_url = first_value(row, URL_KEYS)
        metrics = extract_metrics(row)
        if not stat_date or not re.match(r"^\d{4}-\d{2}-\d{2}$", stat_date):
            skipped_rows += 1
            continue
        if not content_url and all(value is None for value in metrics.values()):
            skipped_rows += 1
            continue
        if not content_url:
            missing_url += 1
            content_url = stable_fallback_url(row, title, stat_date)

        existing = conn.execute(
            "SELECT id FROM articles WHERE monitor_object=? AND monitor_scope=? AND content_url=?",
            (monitor_object, monitor_scope, content_url),
        ).fetchone()
        if existing:
            article_id = existing["id"]
            updated += 1
            conn.execute(
                """
                UPDATE articles
                SET title=COALESCE(?, title), publish_date=COALESCE(?, publish_date), last_seen_at=?,
                    monitor_object=?, monitor_scope=?
                WHERE id=?
                """,
                (title, stat_date, imported_at, monitor_object, monitor_scope, article_id),
            )
        else:
            cur = conn.execute(
                """
                INSERT INTO articles(monitor_object, monitor_scope, content_url, title, publish_date, first_seen_at, last_seen_at)
                VALUES(?,?,?,?,?,?,?)
                """,
                (monitor_object, monitor_scope, content_url, title, stat_date, imported_at, imported_at),
            )
            article_id = cur.lastrowid
            inserted += 1

        raw_json = json.dumps(row, ensure_ascii=False, sort_keys=True)
        current_args = (
            article_id, batch_id, monitor_object, monitor_scope, stat_date, title, metrics["readers"], metrics["shares"], metrics["follows"],
            metrics["delivery_read_rate"], metrics["completion_rate"], raw_json, imported_at,
        )
        conn.execute(
            """
            INSERT INTO article_metrics_current(
                article_id, batch_id, monitor_object, monitor_scope, stat_date, title, readers, shares, follows,
                delivery_read_rate, completion_rate, raw_json, updated_at
            )
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(article_id) DO UPDATE SET
                batch_id=excluded.batch_id,
                monitor_object=excluded.monitor_object,
                monitor_scope=excluded.monitor_scope,
                stat_date=excluded.stat_date,
                title=excluded.title,
                readers=excluded.readers,
                shares=excluded.shares,
                follows=excluded.follows,
                delivery_read_rate=excluded.delivery_read_rate,
                completion_rate=excluded.completion_rate,
                raw_json=excluded.raw_json,
                updated_at=excluded.updated_at
            """,
            current_args,
        )
        conn.execute(
            """
            INSERT INTO article_metric_snapshots(
                article_id, batch_id, monitor_object, monitor_scope, stat_date, title, readers, shares, follows,
                delivery_read_rate, completion_rate, raw_json, imported_at
            )
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(batch_id, article_id) DO UPDATE SET
                monitor_object=excluded.monitor_object,
                monitor_scope=excluded.monitor_scope,
                stat_date=excluded.stat_date,
                title=excluded.title,
                readers=excluded.readers,
                shares=excluded.shares,
                follows=excluded.follows,
                delivery_read_rate=excluded.delivery_read_rate,
                completion_rate=excluded.completion_rate,
                raw_json=excluded.raw_json,
                imported_at=excluded.imported_at
            """,
            (
                article_id, batch_id, monitor_object, monitor_scope, stat_date, title, metrics["readers"], metrics["shares"], metrics["follows"],
                metrics["delivery_read_rate"], metrics["completion_rate"], raw_json, imported_at,
            ),
        )

    conn.execute(
        "UPDATE import_batches SET inserted_articles=?, updated_articles=?, note=? WHERE id=?",
        (inserted, updated, f"{note}; missing_url={missing_url}".strip("; "), batch_id),
    )
    conn.commit()
    return {
        "batch_id": batch_id,
        "rows": len(rows),
        "inserted_articles": inserted,
        "updated_articles": updated,
        "missing_url": missing_url,
        "skipped_rows": skipped_rows,
        "monitor_object": monitor_object,
        "monitor_scope": monitor_scope,
    }


def import_csv(conn, path, note=None, monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=None):
    rows, encoding, source_hash = read_csv(path)
    return upsert_rows(
        conn,
        rows,
        source=str(Path(path).resolve()),
        source_hash=source_hash,
        note=note or f"encoding={encoding}",
        monitor_object=monitor_object,
        monitor_scope=monitor_scope,
    )


def load_env(path=ENV_PATH):
    env = {}
    if not path.exists():
        return env
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def latest_import_rows(conn, monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=DEFAULT_MONITOR_SCOPE):
    init_db(conn)
    batch = conn.execute(
        """
        SELECT id, monitor_object, monitor_scope, source, imported_at, row_count
        FROM import_batches
        WHERE monitor_object=? AND monitor_scope=?
        ORDER BY id DESC
        LIMIT 1
        """,
        (monitor_object, monitor_scope),
    ).fetchone()
    if not batch:
        return None, []
    rows = conn.execute(
        """
        SELECT
            COALESCE(s.title, a.title) AS title,
            s.stat_date,
            a.content_url,
            s.readers,
            s.shares,
            s.follows,
            s.delivery_read_rate,
            s.completion_rate
        FROM article_metric_snapshots s
        JOIN articles a ON a.id = s.article_id
        WHERE s.batch_id=?
        ORDER BY COALESCE(s.readers, 0) DESC
        """,
        (batch["id"],),
    ).fetchall()
    return dict(batch), [dict(r) for r in rows]


def scoped_rows_for_period(conn, monitor_object, monitor_scope, start="", end=""):
    init_db(conn)
    where, params = where_date_between("c", "stat_date", start, end)
    scope_where, scope_params = where_object_scope("c", monitor_object, monitor_scope)
    rows = conn.execute(
        f"""
        SELECT
            COALESCE(c.title, a.title) AS title,
            c.stat_date,
            a.content_url,
            c.readers,
            c.shares,
            c.follows,
            c.delivery_read_rate,
            c.completion_rate
        FROM article_metrics_current c
        JOIN articles a ON a.id = c.article_id
        WHERE 1=1 {where} {scope_where}
        ORDER BY COALESCE(c.readers, 0) DESC
        """,
        params + scope_params,
    ).fetchall()
    batch = conn.execute(
        """
        SELECT id, monitor_object, monitor_scope, source, imported_at, row_count
        FROM import_batches
        WHERE monitor_object=? AND monitor_scope=?
        ORDER BY id DESC
        LIMIT 1
        """,
        (monitor_object, monitor_scope),
    ).fetchone()
    return dict(batch) if batch else None, [dict(r) for r in rows]


def latest_ai_analysis(conn, monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=DEFAULT_MONITOR_SCOPE):
    init_db(conn)
    row = conn.execute(
        """
        SELECT
            ai.id,
            ai.batch_id,
            ai.monitor_object,
            ai.monitor_scope,
            ai.start_date,
            ai.end_date,
            ai.model,
            ai.article_count,
            ai.analysis,
            ai.created_at,
            b.imported_at AS batch_imported_at
        FROM ai_analyses ai
        JOIN import_batches b ON b.id = ai.batch_id
        WHERE ai.monitor_object=? AND ai.monitor_scope=?
        ORDER BY ai.id DESC
        LIMIT 1
        """,
        (monitor_object, monitor_scope),
    ).fetchone()
    return dict(row) if row else None


def save_ai_analysis(conn, result):
    created_at = dt.datetime.now().isoformat(timespec="seconds")
    conn.execute(
        """
        INSERT INTO ai_analyses(batch_id, monitor_object, monitor_scope, start_date, end_date, model, article_count, analysis, created_at)
        VALUES(?,?,?,?,?,?,?,?,?)
        """,
        (
            result["batch"]["id"],
            result["batch"].get("monitor_object", DEFAULT_MONITOR_OBJECT),
            result["batch"].get("monitor_scope", DEFAULT_MONITOR_SCOPE),
            result.get("start_date"),
            result.get("end_date"),
            result["model"],
            result["article_count"],
            result["analysis"],
            created_at,
        ),
    )
    conn.commit()
    result["created_at"] = created_at
    return result


def build_ai_prompt(batch, rows):
    compact_rows = [
        {
            "title": r["title"],
            "date": r["stat_date"],
            "readers": r["readers"],
            "shares": r["shares"],
            "follows": r["follows"],
            "delivery_read_rate_pct": r["delivery_read_rate"],
            "completion_rate_pct": r["completion_rate"],
            "url": r["content_url"],
        }
        for r in rows
    ]
    data_json = json.dumps(compact_rows, ensure_ascii=False, indent=2)
    return f"""你是公众号内容增长分析顾问。请基于最后一次导入的数据，分析文章内容特征与阅读人数、分享人数、阅读后关注人数、送达阅读率、阅读完成率之间的关系。

注意：
1. 当前可用的内容信息主要是文章标题、文章日期、URL 和表现数据；如果无法判断正文细节，请明确说明是基于标题与指标的推断。
2. 找出表现优秀文章的共同特征、表现低迷文章的可能原因。
3. 分析阅读、分享、关注、完成率之间是否存在明显背离，例如阅读高但关注低、完成率高但传播弱。
4. 给出下一阶段选题、标题、发布节奏、转化设计方面的具体建议。
5. 输出中文，结构清晰，优先给结论，不要复述全部原始数据。

导入批次：
- batch_id: {batch["id"]}
- imported_at: {batch["imported_at"]}
- row_count: {batch["row_count"]}

文章数据：
{data_json}
"""


def top_bottom(rows, key, limit=10):
    valid = [row for row in rows if row.get(key) is not None]
    desc = sorted(valid, key=lambda row: row.get(key) or 0, reverse=True)[:limit]
    asc = sorted(valid, key=lambda row: row.get(key) or 0)[:limit]
    return desc, asc


def slim_video_row(row):
    return {
        "视频描述": row["title"],
        "发布时间": row["stat_date"],
        "播放量": row["readers"],
        "分享量": row["shares"],
        "关注量": row["follows"],
        "推荐": row["delivery_read_rate"],
        "完播率_pct": row["completion_rate"],
        "视频ID": row["content_url"],
    }


def build_video_ai_prompt(batch, rows, start="", end=""):
    views_top, views_bottom = top_bottom(rows, "readers")
    follows_top, follows_bottom = top_bottom(rows, "follows")
    payload = {
        "分析范围": {
            "监测对象": batch.get("monitor_object"),
            "监测范围": "视频号",
            "文章日期开始": start,
            "文章日期结束": end,
            "样本数": len(rows),
            "最近导入批次": batch,
        },
        "播放量前10": [slim_video_row(row) for row in views_top],
        "播放量倒数10": [slim_video_row(row) for row in views_bottom],
        "关注量前10": [slim_video_row(row) for row in follows_top],
        "关注量倒数10": [slim_video_row(row) for row in follows_bottom],
    }
    data_json = json.dumps(payload, ensure_ascii=False, indent=2)
    return f"""你是视频号内容增长分析顾问。请只基于所给数据，分析视频内容描述与播放量、分享量、关注量、推荐、完播率之间的关系。

任务：
1. 分析“播放量前10”的内容共同点，解释为什么更容易获得播放。
2. 分析“播放量倒数10”的内容共同点，解释为什么表现低迷。
3. 分析“关注量前10”的内容共同点，解释为什么更容易带来关注。
4. 分析“关注量倒数10”的内容共同点，解释为什么关注转化弱。
5. 对播放高但关注低、播放低但关注高、完播率高但播放低等背离情况做判断。
6. 给出下一阶段视频号选题、开头3秒、标题/话题标签、视频结构、关注转化设计的具体建议。

注意：
- 当前内容信息主要来自视频描述和指标，不要假装看过视频正文画面。
- 输出中文，结构清晰，先给结论，再给证据和建议。
- 不要逐条复述所有数据。

数据：
{data_json}
"""


def call_deepseek_analysis(conn, monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=DEFAULT_MONITOR_SCOPE, start="", end=""):
    env = load_env()
    api_key = env.get("DEEPSEEK_API_KEY") or env.get("DEEPSEEK_API_KEY".lower())
    model = env.get("DEEPSEEK_MODEL", "deepseek-chat")
    if not api_key:
        raise RuntimeError("缺少 DEEPSEEK_API_KEY。请在 env.local 中写入：DEEPSEEK_API_KEY=你的key")
    if monitor_scope == "视频号":
        batch, rows = scoped_rows_for_period(conn, monitor_object, monitor_scope, start, end)
    else:
        batch, rows = latest_import_rows(conn, monitor_object, monitor_scope)
    if not batch or not rows:
        raise RuntimeError("暂无导入数据，请先导入微信导出的 CSV。")
    prompt = build_video_ai_prompt(batch, rows, start, end) if monitor_scope == "视频号" else build_ai_prompt(batch, rows)
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "你擅长公众号内容数据分析，回答务实、具体、可执行。"},
            {"role": "user", "content": prompt},
        ],
        "temperature": 0.3,
    }
    request = urllib.request.Request(
        DEEPSEEK_API_URL,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            result = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"DeepSeek API 请求失败：HTTP {exc.code} {body[:500]}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"DeepSeek API 连接失败：{exc}") from exc
    content = result.get("choices", [{}])[0].get("message", {}).get("content", "")
    if not content:
        raise RuntimeError("DeepSeek API 未返回分析内容。")
    return {
        "batch": batch,
        "article_count": len(rows),
        "model": model,
        "analysis": content,
        "start_date": start or None,
        "end_date": end or None,
    }


def parse_filters(path):
    query = urllib.parse.parse_qs(urllib.parse.urlparse(path).query)
    today = dt.date.today()
    default_start = add_months(today, -6).isoformat()
    default_end = today.isoformat()
    start = query.get("start", [default_start])[0]
    end = query.get("end", [default_end])[0]
    period = query.get("period", ["month"])[0]
    monitor_object = query.get("object", [DEFAULT_MONITOR_OBJECT])[0] or DEFAULT_MONITOR_OBJECT
    monitor_scope = query.get("scope", [DEFAULT_MONITOR_SCOPE])[0] or DEFAULT_MONITOR_SCOPE
    if period not in {"month", "quarter", "year"}:
        period = "month"
    return start, end, period, monitor_object, monitor_scope


def add_months(value, months):
    month_index = value.month - 1 + months
    year = value.year + month_index // 12
    month = month_index % 12 + 1
    days = [31, 29 if year % 4 == 0 and (year % 100 != 0 or year % 400 == 0) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    return dt.date(year, month, min(value.day, days[month - 1]))


def where_date_between(alias, column, start, end):
    clauses = []
    params = []
    if start:
        clauses.append(f"date({alias}.{column}) >= date(?)")
        params.append(start)
    if end:
        clauses.append(f"date({alias}.{column}) <= date(?)")
        params.append(end)
    return (" AND " + " AND ".join(clauses), params) if clauses else ("", params)


def where_object_scope(alias, monitor_object, monitor_scope):
    return f" AND {alias}.monitor_object=? AND {alias}.monitor_scope=?", [monitor_object, monitor_scope]


def period_expr(period, column):
    if period == "quarter":
        return f"strftime('%Y', {column}) || '-Q' || ((CAST(strftime('%m', {column}) AS INTEGER) + 2) / 3)"
    if period == "year":
        return f"strftime('%Y', {column})"
    return f"strftime('%Y-%m', {column})"


def dashboard_data(conn, start="", end="", period="month", monitor_object=DEFAULT_MONITOR_OBJECT, monitor_scope=DEFAULT_MONITOR_SCOPE):
    init_db(conn)
    current_where, current_params = where_date_between("c", "stat_date", start, end)
    snapshot_where, snapshot_params = where_date_between("s", "stat_date", start, end)
    current_scope_where, current_scope_params = where_object_scope("c", monitor_object, monitor_scope)
    snapshot_scope_where, snapshot_scope_params = where_object_scope("s", monitor_object, monitor_scope)
    batch_scope_where, batch_scope_params = where_object_scope("import_batches", monitor_object, monitor_scope)
    current_where += current_scope_where
    current_params += current_scope_params
    snapshot_where += snapshot_scope_where
    snapshot_params += snapshot_scope_params
    batch_where = ""
    batch_params = batch_scope_params
    period_sql = period_expr(period, "s.stat_date")
    available_objects = conn.execute(
        "SELECT DISTINCT monitor_object FROM import_batches ORDER BY monitor_object"
    ).fetchall()
    available_scopes = conn.execute(
        "SELECT DISTINCT monitor_scope FROM import_batches WHERE monitor_object=? ORDER BY monitor_scope",
        (monitor_object,),
    ).fetchall()

    summary = conn.execute(
        f"""
        SELECT
            COUNT(*) AS articles,
            COALESCE(SUM(c.readers), 0) AS readers,
            COALESCE(SUM(c.shares), 0) AS shares,
            COALESCE(SUM(c.follows), 0) AS follows,
            AVG(c.delivery_read_rate) AS avg_delivery_read_rate,
            AVG(c.completion_rate) AS avg_completion_rate,
            MIN(date(c.stat_date)) AS min_article_date,
            MAX(date(c.stat_date)) AS max_article_date
        FROM article_metrics_current c
        WHERE 1=1 {current_where}
        """,
        current_params,
    ).fetchone()
    articles = conn.execute(
        f"""
        SELECT
            a.content_url,
            COALESCE(c.title, a.title) AS title,
            c.stat_date,
            date(c.updated_at) AS imported_date,
            c.readers,
            c.shares,
            c.follows,
            c.delivery_read_rate,
            c.completion_rate,
            c.updated_at
        FROM articles a
        JOIN article_metrics_current c ON c.article_id = a.id
        WHERE 1=1 {current_where}
        ORDER BY COALESCE(c.readers, 0) DESC, c.updated_at DESC
        LIMIT 1000
        """,
        current_params,
    ).fetchall()
    batches = conn.execute(
        f"""
        SELECT id, source, imported_at, row_count, inserted_articles, updated_articles, note
        FROM import_batches
        WHERE 1=1 {batch_scope_where}
        ORDER BY id DESC
        LIMIT 50
        """,
        batch_params,
    ).fetchall()
    period_compare = conn.execute(
        f"""
        SELECT
            {period_sql} AS period,
            COUNT(DISTINCT s.article_id) AS articles,
            COALESCE(SUM(s.readers), 0) AS readers,
            COALESCE(SUM(s.shares), 0) AS shares,
            COALESCE(SUM(s.follows), 0) AS follows,
            AVG(s.delivery_read_rate) AS avg_delivery_read_rate,
            AVG(s.completion_rate) AS avg_completion_rate
        FROM article_metric_snapshots s
        WHERE 1=1 {snapshot_where}
        GROUP BY period
        ORDER BY period
        """,
        snapshot_params,
    ).fetchall()
    latest_periods = [r["period"] for r in period_compare][-2:]
    period_delta = {}
    if len(latest_periods) == 2:
        prev = dict(period_compare[-2])
        curr = dict(period_compare[-1])
        for key in ("articles", "readers", "shares", "follows", "avg_delivery_read_rate", "avg_completion_rate"):
            base = prev.get(key) or 0
            now = curr.get(key) or 0
            period_delta[key] = {
                "value": now - base,
                "rate": None if base == 0 else (now - base) / base * 100,
            }
    return {
        "filters": {"start": start, "end": end, "period": period, "object": monitor_object, "scope": monitor_scope},
        "available_objects": [r["monitor_object"] for r in available_objects],
        "available_scopes": [r["monitor_scope"] for r in available_scopes],
        "scope_labels": SCOPE_LABELS.get(monitor_scope, SCOPE_LABELS[DEFAULT_MONITOR_SCOPE]),
        "summary": dict(summary),
        "articles": [dict(r) for r in articles],
        "batches": [dict(r) for r in batches],
        "period_compare": [dict(r) for r in period_compare],
        "period_delta": period_delta,
        "latest_ai_analysis": latest_ai_analysis(conn, monitor_object, monitor_scope),
        "metrics": [{"field": field, "label": label} for field, label, _ in CORE_METRICS],
    }


def render_dashboard(data):
    payload = json.dumps(data, ensure_ascii=False)
    db_path = html.escape(str(DB_PATH))
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>公众号文章数据分析</title>
  <style>
    :root {{ --ink:#20242c; --muted:#667085; --line:#d8dee8; --bg:#f6f7f9; --panel:#fff; --green:#177565; --blue:#2f5f9f; --orange:#b65b16; }}
    * {{ box-sizing:border-box; }}
    body {{ margin:0; font-family:"Segoe UI","Microsoft YaHei",Arial,sans-serif; background:var(--bg); color:var(--ink); }}
    header {{ padding:20px 28px 12px; background:#fff; border-bottom:1px solid var(--line); }}
    h1 {{ margin:0 0 6px; font-size:26px; letter-spacing:0; }}
    main {{ padding:18px 28px 34px; }}
    .muted {{ color:var(--muted); font-size:13px; }}
    .toolbar {{ display:flex; flex-wrap:wrap; gap:10px; align-items:end; margin:0 0 16px; padding:12px; background:#fff; border:1px solid var(--line); border-radius:8px; }}
    label {{ display:grid; gap:5px; color:var(--muted); font-size:12px; }}
    input, select, button {{ height:34px; border:1px solid #cbd5e1; border-radius:6px; background:#fff; padding:0 10px; font:14px "Segoe UI","Microsoft YaHei",Arial,sans-serif; }}
    button {{ background:#177565; color:#fff; border-color:#177565; cursor:pointer; }}
    .stats {{ display:grid; grid-template-columns:repeat(6,minmax(130px,1fr)); gap:10px; margin-bottom:16px; }}
    .stat, .panel {{ background:var(--panel); border:1px solid var(--line); border-radius:8px; }}
    .stat {{ padding:13px 14px; min-width:0; }}
    .label {{ color:var(--muted); font-size:12px; white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }}
    .value {{ margin-top:7px; font-size:22px; font-weight:700; }}
    .grid {{ display:grid; grid-template-columns:minmax(420px,1fr) minmax(420px,1fr); gap:14px; }}
    .panel {{ padding:14px; min-width:0; }}
    .wide {{ grid-column:1 / -1; }}
    .period-layout {{ display:grid; grid-template-columns:40% 60%; gap:12px; align-items:start; }}
    .period-layout .table-wrap {{ max-height:340px; }}
    h2 {{ margin:0 0 10px; font-size:17px; }}
    svg {{ width:100%; height:250px; border:1px solid #edf0f5; border-radius:6px; background:#fff; }}
    #topReads {{ height:340px; }}
    table {{ width:100%; border-collapse:collapse; font-size:13px; }}
    th, td {{ border-bottom:1px solid #edf0f5; padding:8px; text-align:left; vertical-align:top; }}
    th {{ position:sticky; top:0; z-index:1; background:#fbfcfe; color:#344054; }}
    th.sortable {{ cursor:pointer; user-select:none; }}
    th.sortable:hover {{ background:#edf4f1; color:#177565; }}
    th.sorted {{ color:#177565; }}
    td.num, th.num {{ text-align:right; white-space:nowrap; }}
    .table-wrap {{ max-height:520px; overflow:auto; border:1px solid #edf0f5; border-radius:6px; }}
    .url {{ max-width:140px; white-space:nowrap; }}
    .url a {{ color:#177565; text-decoration:none; font-weight:600; }}
    .url a:hover {{ text-decoration:underline; }}
    .ai-actions {{ display:flex; gap:10px; align-items:center; margin-bottom:10px; }}
    .ai-result {{ min-height:180px; max-height:620px; overflow:auto; border:1px solid #edf0f5; border-radius:6px; padding:14px 16px; background:#fbfcfe; font-size:14px; line-height:1.75; white-space:pre-wrap; }}
    .ai-result.loading {{ color:var(--muted); }}
    .ai-result.error {{ color:#b42318; background:#fff7f7; border-color:#f4c7c7; }}
    @media (max-width:1100px) {{ .stats {{ grid-template-columns:repeat(2,1fr); }} .grid {{ grid-template-columns:1fr; }} .period-layout {{ grid-template-columns:1fr; }} }}
    @media (max-width:700px) {{ main, header {{ padding-left:14px; padding-right:14px; }} .stats {{ grid-template-columns:1fr; }} }}
  </style>
</head>
<body>
<header>
  <h1>公众号文章数据分析</h1>
  <div class="muted">本地 SQLite：{db_path}</div>
</header>
<main>
  <section class="toolbar">
    <label>监测对象<select id="objectSelect"></select></label>
    <label>监测范围<select id="scopeSelect"></select></label>
    <label>文章开始日期<input id="startDate" type="date"></label>
    <label>文章结束日期<input id="endDate" type="date"></label>
    <label>对比粒度<select id="period"><option value="month">月度</option><option value="quarter">季度</option><option value="year">年度</option></select></label>
    <button id="applyBtn">应用筛选</button>
    <button id="resetBtn" type="button">重置</button>
  </section>
  <section class="stats" id="stats"></section>
  <section class="grid">
    <div class="panel">
      <h2>核心指标总览</h2>
      <svg id="metricBars"></svg>
    </div>
    <div class="panel">
      <h2 id="topReadsTitle">阅读人数 Top 15</h2>
      <svg id="topReads"></svg>
    </div>
    <div class="panel wide">
      <h2>时间段对比</h2>
      <div class="period-layout">
        <svg id="periodChart"></svg>
        <div class="table-wrap"><table id="periodTable"></table></div>
      </div>
    </div>
    <div class="panel wide">
      <h2>AI 内容分析</h2>
      <div class="ai-actions">
        <button id="aiAnalyzeBtn" type="button">分析最后一次导入</button>
        <span class="muted">使用 env.local 中的 DEEPSEEK_API_KEY，仅在本机后端调用。</span>
      </div>
      <div id="aiResult" class="ai-result"></div>
    </div>
    <div class="panel wide">
      <h2>文章最新数据表</h2>
      <div class="table-wrap"><table id="articleTable"></table></div>
    </div>
    <div class="panel">
      <h2 id="rateTitle">阅读完成率 Top 20</h2>
      <div class="table-wrap"><table id="rateTable"></table></div>
    </div>
    <div class="panel">
      <h2>导入记录</h2>
      <div class="table-wrap"><table id="batchTable"></table></div>
    </div>
  </section>
</main>
<script>
const DATA = {payload};
const LABELS = DATA.scope_labels || {{}};
const isVideoScope = (DATA.filters?.scope || '') === '视频号';
const fmt = new Intl.NumberFormat('zh-CN', {{ maximumFractionDigits: 2 }});
const pct = v => v == null ? '' : `${{fmt.format(v)}}%`;
const num = v => v == null ? '' : fmt.format(v);
const deliveryFmt = v => isVideoScope ? num(v) : pct(v);
function esc(v) {{ return String(v ?? '').replace(/[&<>"']/g, s => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[s])); }}
function table(id, cols, rows) {{
  document.getElementById(id).innerHTML = '<thead><tr>' + cols.map(c => `<th class="${{c[2] || ''}}">${{esc(c[0])}}</th>`).join('') + '</tr></thead><tbody>' +
    rows.map(r => '<tr>' + cols.map(c => `<td class="${{c[2] || ''}}">${{c[4] ? c[1](r) : esc(c[1](r))}}</td>`).join('') + '</tr>').join('') + '</tbody>';
}}
const sortState = {{}};
function sortableTable(id, cols, rows) {{
  const state = sortState[id] || {{ index: 0, direction: 'asc' }};
  sortState[id] = state;
  const sortedRows = [...rows].sort((a, b) => {{
    const col = cols[state.index];
    const av = col[3] ? col[3](a) : col[1](a);
    const bv = col[3] ? col[3](b) : col[1](b);
    const aNum = typeof av === 'number' ? av : Number(String(av ?? '').replace(/[% ,]/g, ''));
    const bNum = typeof bv === 'number' ? bv : Number(String(bv ?? '').replace(/[% ,]/g, ''));
    let result;
    if (Number.isFinite(aNum) && Number.isFinite(bNum) && String(av ?? '') !== '' && String(bv ?? '') !== '') {{
      result = aNum - bNum;
    }} else {{
      result = String(av ?? '').localeCompare(String(bv ?? ''), 'zh-CN', {{ numeric: true }});
    }}
    return state.direction === 'asc' ? result : -result;
  }});
  const tableEl = document.getElementById(id);
  tableEl.innerHTML = '<thead><tr>' + cols.map((c, index) => {{
    const marker = index === state.index ? (state.direction === 'asc' ? ' ↑' : ' ↓') : '';
    return `<th data-index="${{index}}" class="${{c[2] || ''}} sortable ${{index === state.index ? 'sorted' : ''}}">${{esc(c[0])}}${{marker}}</th>`;
  }}).join('') + '</tr></thead><tbody>' +
    sortedRows.map(r => '<tr>' + cols.map(c => `<td class="${{c[2] || ''}}">${{c[4] ? c[1](r) : esc(c[1](r))}}</td>`).join('') + '</tr>').join('') + '</tbody>';
  tableEl.querySelectorAll('th.sortable').forEach(th => {{
    th.onclick = () => {{
      const index = Number(th.dataset.index);
      if (state.index === index) {{
        state.direction = state.direction === 'asc' ? 'desc' : 'asc';
      }} else {{
        state.index = index;
        state.direction = cols[index][2] === 'num' ? 'desc' : 'asc';
      }}
      sortableTable(id, cols, rows);
    }};
  }});
}}
function shortenText(text, maxChars) {{
  const value = String(text || '');
  return value.length > maxChars ? `${{value.slice(0, maxChars - 1)}}…` : value;
}}
function drawHorizontalBars(id, rows, label, value, color) {{
  const svg = document.getElementById(id);
  const isTopReads = id === 'topReads';
  const w = 900;
  const h = isTopReads ? 340 : 250;
  const left = isTopReads ? 380 : 205;
  const right = 88;
  const top = 12;
  const bottom = 12;
  const fontSize = isTopReads ? 14 : 15;
  const rowH = Math.max(isTopReads ? 20 : 34, Math.floor((h - top - bottom) / Math.max(1, rows.length)));
  const max = Math.max(1, ...rows.map(value).filter(v => v != null));
  svg.setAttribute('viewBox', `0 0 ${{w}} ${{h}}`);
  svg.innerHTML = rows.map((r, i) => {{
    const y = top + i * rowH;
    const raw = value(r) || 0;
    const bw = (w - left - right) * raw / max;
    const barH = Math.max(isTopReads ? 11 : 15, rowH - (isTopReads ? 7 : 12));
    const labelText = shortenText(label(r), isTopReads ? 30 : 18);
    const textY = y + Math.round(barH / 2) + Math.round(fontSize / 3);
    return `<text x="${{left - 12}}" y="${{textY}}" font-size="${{fontSize}}" text-anchor="end"><title>${{esc(label(r))}}</title>${{esc(labelText)}}</text>
      <rect x="${{left}}" y="${{y}}" width="${{bw}}" height="${{barH}}" fill="${{color}}"></rect>
      <text x="${{Math.min(left + bw + 10, w - 54)}}" y="${{textY}}" font-size="${{fontSize}}">${{num(raw)}}</text>`;
  }}).join('');
}}
function drawPeriodBars() {{
  const rows = DATA.period_compare || [];
  const svg = document.getElementById('periodChart');
  const w = 560, h = 300, left = 74, right = 42, top = 28;
  const rowH = Math.max(38, Math.floor((h - top - 14) / Math.max(1, rows.length)));
  const labelSize = 15;
  const valueSize = 12;
  const max = Math.max(1, ...rows.flatMap(r => [r.readers || 0, r.shares || 0, r.follows || 0]));
  svg.setAttribute('viewBox', `0 0 ${{w}} ${{h}}`);
  if (!rows.length) {{ svg.innerHTML = '<text x="18" y="34" font-size="15">当前文章日期范围内暂无数据</text>'; return; }}
  svg.innerHTML = rows.map((r, i) => {{
    const y = top + i * rowH;
    const vals = [
      ['#2f5f9f', r.readers || 0, '阅读'],
      ['#177565', r.shares || 0, '分享'],
      ['#b65b16', r.follows || 0, '关注'],
    ];
    return `<text x="12" y="${{y + 22}}" font-size="${{labelSize}}">${{esc(r.period)}}</text>` + vals.map((v, j) => {{
      const bw = (w - left - right) * v[1] / max;
      const barY = y + 2 + j * 11;
      return `<rect x="${{left}}" y="${{barY}}" width="${{bw}}" height="8" fill="${{v[0]}}"></rect>`;
    }}).join('') + `<text x="${{Math.min(left + (w - left - right) * (r.readers || 0) / max + 6, w - 34)}}" y="${{y + 10}}" font-size="${{valueSize}}">${{num(r.readers || 0)}}</text>`;
  }}).join('') + '<text x="12" y="18" font-size="14">蓝：阅读人数 绿：分享人数 橙：阅读后关注人数</text>';
}}
function totalWithAverage(total, count) {{
  const avg = count ? total / count : 0;
  return `${{num(total || 0)}} / ${{num(avg)}}`;
}}
function applyFilters(reset=false) {{
  const params = new URLSearchParams();
  if (!reset && objectSelect.value) params.set('object', objectSelect.value);
  if (!reset && scopeSelect.value) params.set('scope', scopeSelect.value);
  if (!reset && startDate.value) params.set('start', startDate.value);
  if (!reset && endDate.value) params.set('end', endDate.value);
  if (!reset && period.value) params.set('period', period.value);
  location.search = params.toString();
}}
async function runAiAnalysis() {{
  const button = document.getElementById('aiAnalyzeBtn');
  const result = document.getElementById('aiResult');
  button.disabled = true;
  result.className = 'ai-result loading';
  result.textContent = '正在调用 DeepSeek 分析最后一次导入的数据，请稍候...';
  try {{
    const params = new URLSearchParams();
    if (objectSelect.value) params.set('object', objectSelect.value);
    if (scopeSelect.value) params.set('scope', scopeSelect.value);
    if (startDate.value) params.set('start', startDate.value);
    if (endDate.value) params.set('end', endDate.value);
    const response = await fetch(`/ai-analysis?${{params.toString()}}`, {{ method: 'POST' }});
    const data = await response.json();
    if (!response.ok || !data.ok) throw new Error(data.error || 'AI 分析请求失败');
    result.className = 'ai-result';
    result.textContent = formatAiAnalysis(data);
  }} catch (error) {{
    result.className = 'ai-result error';
    result.textContent = error.message || String(error);
  }} finally {{
    button.disabled = false;
  }}
}}
function formatAiAnalysis(data) {{
  const created = data.created_at ? `\\n生成时间：${{data.created_at}}` : '';
  const batchId = data.batch?.id || data.batch_id || '';
  return `模型：${{data.model}}\\n导入批次：${{batchId}}，文章数：${{data.article_count}}${{created}}\\n\\n${{data.analysis}}`;
}}
function loadLatestAiAnalysis() {{
  const result = document.getElementById('aiResult');
  const latest = DATA.latest_ai_analysis;
  if (latest) {{
    result.className = 'ai-result';
    result.textContent = formatAiAnalysis(latest);
  }} else {{
    result.className = 'ai-result';
    result.textContent = '暂无本地 AI 分析。点击按钮后，将把最后一次导入的全部文章标题和指标发送给 DeepSeek，生成内容表现分析与建议。';
  }}
}}
function boot() {{
  const f = DATA.filters || {{}};
  objectSelect.innerHTML = (DATA.available_objects?.length ? DATA.available_objects : [f.object || '第3种人']).map(x => `<option value="${{esc(x)}}">${{esc(x)}}</option>`).join('');
  scopeSelect.innerHTML = (DATA.available_scopes?.length ? DATA.available_scopes : [f.scope || '公众号']).map(x => `<option value="${{esc(x)}}">${{esc(x)}}</option>`).join('');
  objectSelect.value = f.object || '第3种人';
  scopeSelect.value = f.scope || '公众号';
  startDate.value = f.start || '';
  endDate.value = f.end || '';
  period.value = f.period || 'month';
  applyBtn.onclick = () => applyFilters(false);
  resetBtn.onclick = () => applyFilters(true);
  objectSelect.onchange = () => applyFilters(false);
  scopeSelect.onchange = () => applyFilters(false);
  aiAnalyzeBtn.onclick = runAiAnalysis;
  loadLatestAiAnalysis();
  const s = DATA.summary || {{}};
  topReadsTitle.textContent = `${{LABELS.primary || '阅读人数'}} Top 15`;
  rateTitle.textContent = `${{LABELS.completion_rate || '阅读完成率'}} Top 20`;
  document.getElementById('stats').innerHTML = [
    [`${{LABELS.item || '文章'}}数`, num(s.articles || 0)],
    [LABELS.primary || '阅读人数', num(s.readers || 0)],
    [LABELS.shares || '分享人数', num(s.shares || 0)],
    [LABELS.follows || '阅读后关注人数', num(s.follows || 0)],
    [`平均${{LABELS.delivery_rate || '送达阅读率'}}`, deliveryFmt(s.avg_delivery_read_rate)],
    [`平均${{LABELS.completion_rate || '阅读完成率'}}`, pct(s.avg_completion_rate)]
  ].map(x => `<div class="stat"><div class="label">${{x[0]}}</div><div class="value">${{esc(x[1])}}</div></div>`).join('');
  drawHorizontalBars('metricBars', [
    {{ label:LABELS.primary || '阅读人数', value:s.readers || 0 }},
    {{ label:LABELS.shares || '分享人数', value:s.shares || 0 }},
    {{ label:LABELS.follows || '阅读后关注人数', value:s.follows || 0 }},
    {{ label:`平均${{LABELS.delivery_rate || '送达阅读率'}}`, value:s.avg_delivery_read_rate || 0 }},
    {{ label:`平均${{LABELS.completion_rate || '阅读完成率'}}`, value:s.avg_completion_rate || 0 }}
  ], r => r.label, r => r.value, '#177565');
  drawHorizontalBars('topReads', DATA.articles.slice(0, 15), r => r.title || r.content_url, r => r.readers || 0, '#2f5f9f');
  drawPeriodBars();
  table('periodTable', [
    ['时间段', r => r.period],
    [`${{LABELS.item || '文章'}}数`, r => num(r.articles), 'num'],
    [`${{LABELS.primary || '阅读人数'}} / 平均值`, r => totalWithAverage(r.readers || 0, r.articles || 0), 'num'],
    [`${{LABELS.shares || '分享人数'}} / 平均值`, r => totalWithAverage(r.shares || 0, r.articles || 0), 'num'],
    [`${{LABELS.follows || '阅读后关注人数'}} / 平均值`, r => totalWithAverage(r.follows || 0, r.articles || 0), 'num'],
    [`平均${{LABELS.delivery_rate || '送达阅读率'}}`, r => deliveryFmt(r.avg_delivery_read_rate), 'num'],
    [`平均${{LABELS.completion_rate || '阅读完成率'}}`, r => pct(r.avg_completion_rate), 'num']
  ], DATA.period_compare || []);
  sortableTable('articleTable', [
    [LABELS.title || '标题', r => r.title || '', '', r => r.title || ''],
    ['文章日期', r => r.stat_date || '', '', r => r.stat_date || ''],
    [LABELS.primary || '阅读人数', r => num(r.readers), 'num', r => r.readers ?? -Infinity],
    [LABELS.shares || '分享人数', r => num(r.shares), 'num', r => r.shares ?? -Infinity],
    [LABELS.follows || '阅读后关注人数', r => num(r.follows), 'num', r => r.follows ?? -Infinity],
    [LABELS.delivery_rate || '送达阅读率', r => deliveryFmt(r.delivery_read_rate), 'num', r => r.delivery_read_rate ?? -Infinity],
    [LABELS.completion_rate || '阅读完成率', r => pct(r.completion_rate), 'num', r => r.completion_rate ?? -Infinity],
    ['内容 URL', r => `<a href="${{esc(r.content_url)}}" target="_blank" rel="noopener noreferrer">查看原文</a>`, 'url', r => r.content_url || '', true]
  ], DATA.articles);  table('rateTable', [
    ['标题', r => r.title || ''],
    ['阅读人数', r => num(r.readers), 'num'],
    [LABELS.delivery_rate || '送达阅读率', r => deliveryFmt(r.delivery_read_rate), 'num'],
    [LABELS.completion_rate || '阅读完成率', r => pct(r.completion_rate), 'num']
  ], DATA.articles.filter(r => r.completion_rate != null).sort((a,b) => b.completion_rate - a.completion_rate).slice(0,20));
  table('batchTable', [
    ['ID', r => r.id],
    ['采集/导入时间', r => r.imported_at],
    ['行数', r => r.row_count, 'num'],
    ['新增文章', r => r.inserted_articles, 'num'],
    ['更新文章', r => r.updated_articles, 'num'],
    ['来源', r => String(r.source).split(/[\\\\/]/).pop()]
  ], DATA.batches);
}}
boot();
</script>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path != "/ai-analysis":
            self.send_error(404)
            return
        try:
            query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            monitor_object = query.get("object", [DEFAULT_MONITOR_OBJECT])[0] or DEFAULT_MONITOR_OBJECT
            monitor_scope = query.get("scope", [DEFAULT_MONITOR_SCOPE])[0] or DEFAULT_MONITOR_SCOPE
            start = query.get("start", [""])[0]
            end = query.get("end", [""])[0]
            conn = connect()
            result = save_ai_analysis(conn, call_deepseek_analysis(conn, monitor_object, monitor_scope, start, end))
            payload = json.dumps({"ok": True, **result}, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
        except Exception as exc:
            payload = json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False).encode("utf-8")
            self.send_response(400)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        start, end, period, monitor_object, monitor_scope = parse_filters(self.path)
        if urllib.parse.urlparse(self.path).path.startswith("/data"):
            payload = json.dumps(
                dashboard_data(connect(), start, end, period, monitor_object, monitor_scope),
                ensure_ascii=False,
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        page = render_dashboard(
            dashboard_data(connect(), start, end, period, monitor_object, monitor_scope)
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(page)))
        self.end_headers()
        self.wfile.write(page)


def serve(port):
    init_db(connect())
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    if sys.stdout:
        print(f"分析页面已启动：http://127.0.0.1:{port}")
    server.serve_forever()


def main(argv=None):
    parser = argparse.ArgumentParser(description="微信公众号导出数据导入 SQLite 并生成分析页面")
    parser.add_argument("--db", default=str(DB_PATH), help="SQLite 数据库路径")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init")
    p_import = sub.add_parser("import-csv")
    p_import.add_argument("path")
    p_import.add_argument("--note", default="")
    p_import.add_argument("--object", default=DEFAULT_MONITOR_OBJECT, dest="monitor_object")
    p_import.add_argument("--scope", choices=["公众号", "视频号"], default=None, dest="monitor_scope")
    p_serve = sub.add_parser("serve")
    p_serve.add_argument("--port", type=int, default=8765)
    args = parser.parse_args(argv)
    if args.cmd == "init":
        init_db(connect(args.db))
        print(f"SQLite 已初始化：{args.db}")
    elif args.cmd == "import-csv":
        result = import_csv(connect(args.db), args.path, args.note, args.monitor_object, args.monitor_scope)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif args.cmd == "serve":
        serve(args.port)


if __name__ == "__main__":
    main()
