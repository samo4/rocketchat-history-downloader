"""
Description:
    Local viewer and full-text search for the archive produced by
    export-history.py and download-attachments.py.

    On start it (re)indexes changed history files into an SQLite database with
    an FTS5 full-text index, then serves a small web UI on 127.0.0.1 only.

Commands:
    python viewer.py settings.cfg                 # index + serve on http://127.0.0.1:8765
    python viewer.py settings.cfg --port 9000
    python viewer.py settings.cfg --reindex       # rebuild the index from scratch
    python viewer.py settings.cfg --index-only

Search syntax:
    words are ANDed; "exact phrase"; prefix*; -exclude
    filters: room, user, date range, only messages with files
"""
import argparse
import configparser
import json
import mimetypes
import os
import re
import sqlite3
import sys
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (path TEXT PRIMARY KEY, mtime REAL, size INTEGER);
CREATE TABLE IF NOT EXISTS rooms (dir TEXT PRIMARY KEY, rid TEXT, label TEXT);
CREATE TABLE IF NOT EXISTS messages (
    rowid INTEGER PRIMARY KEY,
    id TEXT UNIQUE, rid TEXT, room TEXT, ts TEXT, username TEXT, name TEXT,
    tmid TEXT, tshow INTEGER, tcount INTEGER, has_file INTEGER, t TEXT,
    source TEXT, text TEXT, json TEXT);
CREATE INDEX IF NOT EXISTS ix_room_ts ON messages(room, ts);
CREATE INDEX IF NOT EXISTS ix_tmid ON messages(tmid, ts);
CREATE INDEX IF NOT EXISTS ix_source ON messages(source);
CREATE INDEX IF NOT EXISTS ix_ts ON messages(ts);
CREATE VIRTUAL TABLE IF NOT EXISTS fts USING fts5(
    text, username, content='messages', content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2');
CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO fts(rowid, text, username) VALUES (new.rowid, new.text, new.username);
END;
CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO fts(fts, rowid, text, username)
    VALUES ('delete', old.rowid, old.text, old.username);
END;
"""


def searchable_text(m):
    parts = [m.get('msg') or '']
    def walk(atts):
        for a in atts or []:
            if not isinstance(a, dict):
                continue
            for k in ('title', 'description', 'text', 'author_name'):
                if a.get(k):
                    parts.append(str(a[k]))
            walk(a.get('attachments'))
    walk(m.get('attachments'))
    for f in m.get('files') or ([m['file']] if m.get('file') else []):
        if f and f.get('name'):
            parts.append(f['name'])
    for u in m.get('urls') or []:
        meta = (u or {}).get('meta') or {}
        for k in ('pageTitle', 'ogTitle', 'ogDescription', 'description'):
            if meta.get(k):
                parts.append(meta[k])
    return '\n'.join(parts)


def build_index(db, history_dir, reindex=False, log=print):
    if reindex:
        db.executescript('DROP TABLE IF EXISTS fts; DROP TABLE IF EXISTS messages; '
                         'DROP TABLE IF EXISTS sources; DROP TABLE IF EXISTS rooms;')
    db.executescript(SCHEMA)
    known = {p: (mt, sz) for p, mt, sz in db.execute('SELECT path, mtime, size FROM sources')}
    seen = set()
    changed = 0
    started = time.time()
    files = sorted(Path(history_dir).glob('*/*.json'))
    for i, f in enumerate(files, 1):
        rel = f.relative_to(history_dir).as_posix()
        seen.add(rel)
        st = f.stat()
        if known.get(rel) == (st.st_mtime, st.st_size):
            continue
        with open(f, encoding='utf-8') as fh:
            messages = json.load(fh).get('messages', [])
        room = f.parent.name
        db.execute('DELETE FROM messages WHERE source = ?', (rel,))
        rows = []
        for m in messages:
            u = m.get('u') or {}
            rows.append((m['_id'], m.get('rid'), room, m['ts'], u.get('username'), u.get('name'),
                         m.get('tmid'), 1 if m.get('tshow') else 0, m.get('tcount') or 0,
                         1 if (m.get('file') or m.get('files')) else 0, m.get('t'),
                         rel, searchable_text(m), json.dumps(m, ensure_ascii=False)))
            if m.get('rid'):
                db.execute('INSERT OR IGNORE INTO rooms(dir, rid, label) VALUES (?,?,?)',
                           (room, m['rid'], room))
        # a message id can only live in one day file; drop stale copies elsewhere
        db.executemany('DELETE FROM messages WHERE id = ?', [(r[0],) for r in rows])
        db.executemany('INSERT INTO messages(id, rid, room, ts, username, name, tmid, tshow,'
                       ' tcount, has_file, t, source, text, json)'
                       ' VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)', rows)
        db.execute('INSERT OR REPLACE INTO sources VALUES (?,?,?)',
                   (rel, st.st_mtime, st.st_size))
        changed += 1
        if changed % 2000 == 0:
            db.commit()
            log('  indexed %d/%d files...' % (i, len(files)))
    for rel in set(known) - seen:
        db.execute('DELETE FROM messages WHERE source = ?', (rel,))
        db.execute('DELETE FROM sources WHERE path = ?', (rel,))
    db.commit()
    total = db.execute('SELECT count(*) FROM messages').fetchone()[0]
    log('Index: %d files updated, %d messages, %.0fs' % (changed, total, time.time() - started))


def load_room_labels(db, state_file):
    """Use display names (fname) from the exporter state when available."""
    try:
        import pickle
        with open(state_file, 'rb') as f:
            state = pickle.load(f)
    except Exception:
        return
    for rid, room in state.items():
        if rid != '_meta' and room.get('label'):
            db.execute('UPDATE rooms SET label = ? WHERE dir = ?', (room['label'], room['name']))
    db.commit()


class FileIndex:
    """file id -> local path, from attachment file names <date>_<fileid>_<name>."""

    def __init__(self, attachments_dir):
        self.dir = Path(attachments_dir)
        self.map = {}
        self.scanned = 0.0
        self.lock = threading.Lock()

    def get(self, file_id):
        with self.lock:
            if file_id not in self.map and time.time() - self.scanned > 30:
                self._scan()
            return self.map.get(file_id)

    def _scan(self):
        self.scanned = time.time()
        if not self.dir.is_dir():
            return
        for room in self.dir.iterdir():
            if room.is_dir():
                for f in room.iterdir():
                    parts = f.name.split('_', 2)
                    if len(parts) == 3 and not f.name.endswith('.part'):
                        self.map[parts[1]] = f


def fts_query(q):
    """Turn user input into a safe FTS5 query: terms ANDed, phrases, prefix*, -not."""
    terms = []
    for neg, phrase, word in re.findall(r'(-?)(?:"([^"]+)"|(\S+))', q):
        text = phrase or word
        prefix = not phrase and text.endswith('*')
        text = text.rstrip('*').replace('"', '')
        if not text:
            continue
        term = '"%s"%s' % (text, '*' if prefix else '')
        terms.append(('NOT ' if neg else '') + term)
    positives = [t for t in terms if not t.startswith('NOT ')]
    negatives = [t for t in terms if t.startswith('NOT ')]
    if not positives:
        return None
    return ' AND '.join(positives) + ''.join(' ' + n for n in negatives)


def row_to_msg(row):
    m = json.loads(row['json'])
    m['_room'] = row['room']
    return m


class App:
    def __init__(self, db_path, files):
        self.db_path = db_path
        self.files = files
        self.local = threading.local()

    def db(self):
        if not hasattr(self.local, 'db'):
            c = sqlite3.connect(self.db_path)
            c.row_factory = sqlite3.Row
            self.local.db = c
        return self.local.db

    def rooms(self, _):
        rows = self.db().execute(
            'SELECT r.dir, r.label, count(m.rowid) n, max(m.ts) last FROM rooms r '
            'LEFT JOIN messages m ON m.room = r.dir GROUP BY r.dir ORDER BY last DESC').fetchall()
        return [dict(r) for r in rows]

    def search(self, p):
        where, args = [], []
        q = fts_query(p.get('q', ''))
        if q:
            where.append('m.rowid IN (SELECT rowid FROM fts WHERE fts MATCH ?)')
            args.append(q)
        if p.get('room'):
            where.append('m.room = ?'); args.append(p['room'])
        if p.get('user'):
            where.append('(m.username LIKE ? OR m.name LIKE ?)')
            args += ['%' + p['user'] + '%'] * 2
        if p.get('from'):
            where.append('m.ts >= ?'); args.append(p['from'])
        if p.get('to'):
            where.append('m.ts < ?'); args.append(p['to'] + 'T99')
        if p.get('files'):
            where.append('m.has_file = 1')
        if not where:
            return {'results': [], 'total': 0}
        offset = int(p.get('offset', 0))
        sql_where = ' AND '.join(where)
        total = self.db().execute('SELECT count(*) FROM messages m WHERE ' + sql_where,
                                  args).fetchone()[0]
        rows = self.db().execute(
            'SELECT m.* FROM messages m WHERE %s ORDER BY m.ts DESC LIMIT 50 OFFSET ?'
            % sql_where, args + [offset]).fetchall()
        return {'results': [row_to_msg(r) for r in rows], 'total': total, 'fts': q}

    def timeline(self, p):
        """Main room timeline (no thread replies unless also sent to channel)."""
        room, limit = p['room'], 60
        base = "SELECT * FROM messages WHERE room = ? AND (tmid IS NULL OR tshow = 1) "
        db = self.db()
        if p.get('around'):
            anchor = db.execute('SELECT ts, tmid FROM messages WHERE id = ?',
                                (p['around'],)).fetchone()
            if anchor is None:
                return {'messages': []}
            ts = anchor['ts']
            if anchor['tmid']:  # a thread reply: center on its parent instead
                parent = db.execute('SELECT ts FROM messages WHERE id = ?',
                                    (anchor['tmid'],)).fetchone()
                ts = parent['ts'] if parent else ts
            older = db.execute(base + 'AND ts < ? ORDER BY ts DESC LIMIT ?',
                               (room, ts, limit // 2)).fetchall()
            newer = db.execute(base + 'AND ts >= ? ORDER BY ts ASC LIMIT ?',
                               (room, ts, limit // 2)).fetchall()
            rows = list(reversed(older)) + list(newer)
        elif p.get('before'):
            rows = list(reversed(db.execute(base + 'AND ts < ? ORDER BY ts DESC LIMIT ?',
                                            (room, p['before'], limit)).fetchall()))
        elif p.get('after'):
            rows = db.execute(base + 'AND ts > ? ORDER BY ts ASC LIMIT ?',
                              (room, p['after'], limit)).fetchall()
        elif p.get('date'):
            rows = db.execute(base + 'AND ts >= ? ORDER BY ts ASC LIMIT ?',
                              (room, p['date'], limit)).fetchall()
        else:
            rows = list(reversed(db.execute(base + 'ORDER BY ts DESC LIMIT ?',
                                            (room, limit)).fetchall()))
        return {'messages': [row_to_msg(r) for r in rows]}

    def thread(self, p):
        db = self.db()
        parent = db.execute('SELECT * FROM messages WHERE id = ?', (p['id'],)).fetchone()
        replies = db.execute('SELECT * FROM messages WHERE tmid = ? ORDER BY ts',
                             (p['id'],)).fetchall()
        return {'parent': row_to_msg(parent) if parent else None,
                'replies': [row_to_msg(r) for r in replies]}

    def message(self, p):
        row = self.db().execute('SELECT * FROM messages WHERE id = ?', (p['id'],)).fetchone()
        return {'message': row_to_msg(row) if row else None}


def make_handler(app):
    routes = {'/api/rooms': app.rooms, '/api/search': app.search,
              '/api/timeline': app.timeline, '/api/thread': app.thread,
              '/api/message': app.message}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def send(self, code, body, ctype):
            self.send_response(code)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            url = urlparse(self.path)
            params = {k: v[0] for k, v in parse_qs(url.query).items()}
            try:
                if url.path == '/':
                    body = PAGE.encode('utf-8')
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/html; charset=utf-8')
                    self.send_header('Content-Security-Policy',
                                     "default-src 'self'; img-src 'self' data:; "
                                     "style-src 'unsafe-inline'; script-src 'unsafe-inline'")
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif url.path in routes:
                    body = json.dumps(routes[url.path](params), ensure_ascii=False)
                    self.send(200, body.encode('utf-8'), 'application/json; charset=utf-8')
                elif url.path.startswith('/file/'):
                    path = app.files.get(url.path[6:].split('/')[0])
                    if not path:
                        return self.send(404, b'not downloaded', 'text/plain')
                    ctype = mimetypes.guess_type(path.name)[0] or 'application/octet-stream'
                    data = path.read_bytes()
                    self.send_response(200)
                    self.send_header('Content-Type', ctype)
                    self.send_header('Content-Length', str(len(data)))
                    self.send_header('Cache-Control', 'max-age=86400')
                    self.send_header('X-Content-Type-Options', 'nosniff')
                    if not ctype.startswith(('image/', 'video/', 'audio/')):
                        self.send_header('Content-Disposition', 'attachment')
                    self.end_headers()
                    self.wfile.write(data)
                else:
                    self.send(404, b'not found', 'text/plain')
            except (sqlite3.Error, KeyError, ValueError) as exc:
                self.send(400, json.dumps({'error': str(exc)}).encode(), 'application/json')

    return Handler


PAGE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Chat archive</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
:root{--bg:#fff;--fg:#1d2433;--mut:#6b7385;--line:#e4e7ee;--side:#f5f6f9;--acc:#1d74f5;--hl:#fff3b0;--q:#f0f2f6}
@media (prefers-color-scheme:dark){:root{--bg:#16181d;--fg:#e6e8ee;--mut:#99a0ae;--line:#2b2f38;--side:#1d2027;--acc:#5b9bff;--hl:#5a4b00;--q:#22262e}}
*{box-sizing:border-box}body{margin:0;font:14px/1.45 system-ui,-apple-system,Segoe UI,sans-serif;background:var(--bg);color:var(--fg);display:grid;grid-template-columns:260px 1fr;height:100vh}
aside{background:var(--side);border-right:1px solid var(--line);overflow:auto}
aside h1{font-size:15px;margin:14px 14px 8px}
.room{padding:6px 14px;cursor:pointer;display:flex;justify-content:space-between;gap:8px}
.room:hover,.room.on{background:var(--line)}.room small{color:var(--mut)}
main{display:grid;grid-template-rows:auto 1fr;min-width:0;height:100vh}
form{display:flex;flex-wrap:wrap;gap:6px;padding:10px;border-bottom:1px solid var(--line);align-items:center}
input,select,button{font:inherit;padding:5px 8px;border:1px solid var(--line);border-radius:6px;background:var(--bg);color:var(--fg)}
input[name=q]{flex:1;min-width:220px}button{cursor:pointer}button.pri{background:var(--acc);color:#fff;border-color:var(--acc)}
.panes{display:grid;grid-template-columns:1fr;min-height:0}.panes.thread{grid-template-columns:1fr 420px}
.pane{overflow:auto;padding:6px 14px 40px;min-width:0}.pane+.pane{border-left:1px solid var(--line)}
.bar{display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;background:var(--bg);padding:6px 0;border-bottom:1px solid var(--line);z-index:1;gap:8px}
.msg{padding:6px 4px;border-radius:6px;display:grid;grid-template-columns:1fr;}.msg:hover{background:var(--side)}.msg.target{background:var(--hl)}
.hd{color:var(--mut);font-size:12px}.hd b{color:var(--fg);font-size:14px;margin-right:6px}
.body{white-space:pre-wrap;word-wrap:break-word}.sys{color:var(--mut);font-style:italic}
.body code{background:var(--q);padding:0 3px;border-radius:3px}
blockquote{margin:6px 0;padding:6px 10px;border-left:3px solid var(--acc);background:var(--q);border-radius:4px}
img.att{max-width:min(520px,100%);max-height:420px;border-radius:6px;display:block;margin:6px 0;cursor:zoom-in;border:1px solid var(--line)}
.file{display:inline-block;margin:4px 0;padding:4px 8px;border:1px solid var(--line);border-radius:6px}
.reacts span{display:inline-block;border:1px solid var(--line);border-radius:10px;padding:0 6px;margin:4px 4px 0 0;font-size:12px}
.meta a,.lnk{color:var(--acc);cursor:pointer;text-decoration:none}.meta{font-size:12px;margin-top:2px}
mark{background:var(--hl);color:inherit}.day{text-align:center;color:var(--mut);font-size:12px;margin:12px 0 4px}
.preview{border-left:3px solid var(--line);padding-left:8px;margin:4px 0;font-size:13px;color:var(--mut)}
#zoom{position:fixed;inset:0;background:#000c;display:none;align-items:center;justify-content:center;z-index:9;cursor:zoom-out}#zoom img{max-width:96vw;max-height:96vh}
.empty{color:var(--mut);padding:30px;text-align:center}
</style></head><body>
<aside><h1>Chat archive</h1><div id="rooms"></div></aside>
<main>
<form id="f">
 <input name="q" placeholder='Search… words, "exact phrase", prefix*, -exclude' autocomplete="off">
 <select name="room"><option value="">All rooms</option></select>
 <input name="user" placeholder="user" size="10">
 <input name="from" type="date" title="from"><input name="to" type="date" title="to">
 <label><input type="checkbox" name="files"> with files</label>
 <button class="pri">Search</button>
</form>
<div class="panes" id="panes"><div class="pane" id="left"><div class="empty">Search above or pick a room.</div></div><div class="pane" id="right" hidden></div></div>
</main>
<div id="zoom"><img alt=""></div>
<script>
const $=s=>document.querySelector(s), api=(p,q)=>fetch(p+'?'+new URLSearchParams(q)).then(r=>r.json());
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let rooms={}, cur=null;
const fmt=ts=>ts.slice(0,16).replace('T',' ');
function md(text, terms){
  let h=esc(text);
  h=h.replace(/```([\s\S]*?)```/g,'<code>$1</code>').replace(/`([^`\n]+)`/g,'<code>$1</code>')
     .replace(/(^|[\s(])\*([^*\n]+)\*/g,'$1<b>$2</b>').replace(/(^|[\s(])_([^_\n]+)_/g,'$1<i>$2</i>')
     .replace(/~([^~\n]+)~/g,'<s>$1</s>')
     .replace(/\[([^\]\n]+)\]\((https?:\/\/[^\s)]+)\)/g,'<a href="$2" target="_blank" rel="noopener noreferrer">$1</a>')
     .replace(/(^|[\s(])(https?:\/\/[^\s<)]+)/g,'$1<a href="$2" target="_blank" rel="noopener noreferrer">$2</a>');
  for(const t of terms||[]){ if(t.length<2) continue;
    const re=new RegExp('(?![^<]*>)('+t.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')+')','gi'); h=h.replace(re,'<mark>$1</mark>'); }
  return h;
}
function fileId(url){const m=/\/file-upload\/([^/]+)\//.exec(url||'');return m&&m[1];}
function attHtml(a, m){
  let h='';
  if(a.message_link){ // quoted message
    const qid=(a.message_link.split('msg=')[1]||'');
    h+=`<blockquote><div class="hd"><b>${esc(a.author_name)}</b>${a.ts?fmt(a.ts):''} · <a class="lnk" data-goto="${esc(qid)}">open quoted message</a></div><div class="body">${md(a.text||'')}</div>${(a.attachments||[]).filter(Boolean).map(x=>attHtml(x,m)).join('')}</blockquote>`;
    return h;
  }
  const id=fileId(a.title_link)||fileId(a.image_url);
  const fid=(m.file&&m.file._id&&a.title_link&&a.title_link.includes(m.file._id))?m.file._id:id;
  if(a.image_url||a.image_type){
    const prev=a.image_preview?`data:image/jpeg;base64,${a.image_preview}`:'';
    h+=`<img class="att" loading="lazy" src="/file/${esc(fid)}" data-prev="${esc(prev)}" alt="${esc(a.title)}" title="${esc(a.title)}">`;
  } else if(a.video_url){ h+=`<video controls preload="none" src="/file/${esc(fid)}" style="max-width:520px"></video>`;
  } else if(a.audio_url){ h+=`<audio controls preload="none" src="/file/${esc(fid)}"></audio>`;
  } else if(a.title_link){ h+=`<a class="file" href="/file/${esc(fid)}" target="_blank">📎 ${esc(a.title)}</a>`;}
  if(a.description) h+=`<div class="body">${md(a.description)}</div>`;
  return h;
}
function msgHtml(m, o={}){
  const name=(m.u&&(m.u.name||m.u.username))||'?', terms=o.terms;
  let h=`<div class="msg${o.target===m._id?' target':''}" id="m-${esc(m._id)}"><div><div class="hd"><b>${esc(name)}</b>${fmt(m.ts)}${m.editedAt?' · edited':''}${o.room?` · <a class="lnk" data-room="${esc(m._room)}" data-around="${esc(m._id)}">${esc(rooms[m._room]?.label||m._room)}</a>`:''}</div>`;
  if(m.t) h+=`<div class="sys">${esc(m.t)} ${esc(m.msg)}</div>`;
  else h+=`<div class="body">${md(m.msg||'',terms)}</div>`;
  for(const a of (m.attachments||[]).filter(Boolean)) h+=attHtml(a,m);
  for(const u of (m.urls||[]).filter(Boolean)){ const t=u.meta&&(u.meta.ogTitle||u.meta.pageTitle); if(t) h+=`<div class="preview"><a href="${esc(u.url)}" target="_blank" rel="noopener noreferrer">${esc(t)}</a>${u.meta.ogDescription?'<br>'+esc(u.meta.ogDescription.slice(0,200)):''}</div>`; }
  if(m.reactions) h+='<div class="reacts">'+Object.entries(m.reactions).map(([k,v])=>`<span title="${esc((v.usernames||[]).join(', '))}">${esc(k)} ${(v.usernames||[]).length}</span>`).join('')+'</div>';
  const meta=[];
  if(m.tcount) meta.push(`<a class="lnk" data-thread="${esc(m._id)}">💬 ${m.tcount} repl${m.tcount>1?'ies':'y'}</a>`);
  if(m.tmid&&!o.inThread) meta.push(`<a class="lnk" data-thread="${esc(m.tmid)}" data-target="${esc(m._id)}">↳ in thread</a>`);
  if(meta.length) h+=`<div class="meta">${meta.join(' · ')}</div>`;
  return h+'</div></div>';
}
function withDays(list, o){ let last='', h='';
  for(const m of list){ const d=m.ts.slice(0,10); if(d!==last){h+=`<div class="day">${d}</div>`;last=d;} h+=msgHtml(m,o);} return h; }

async function loadRooms(){
  const r=await api('/api/rooms',{}); const sel=$('select[name=room]');
  $('#rooms').innerHTML=r.map(x=>{rooms[x.dir]=x; return `<div class="room" data-room="${esc(x.dir)}"><span>${esc(x.label)}</span><small>${x.n}</small></div>`}).join('');
  for(const x of r){const o=document.createElement('option');o.value=x.dir;o.textContent=x.label;sel.appendChild(o);}
}
async function openRoom(room, q={}){
  cur={room, msgs:[]}; closeThread();
  document.querySelectorAll('.room').forEach(e=>e.classList.toggle('on',e.dataset.room===room));
  const r=await api('/api/timeline',{room,...q}); cur.msgs=r.messages; renderRoom(q.around);
}
function renderRoom(target){
  const label=rooms[cur.room]?.label||cur.room;
  $('#left').innerHTML=`<div class="bar"><b>${esc(label)}</b><span><a class="lnk" id="older">▲ older</a> · <input type="date" id="jump"> · <a class="lnk" id="newer">newer ▼</a></span></div>`+
    (cur.msgs.length?withDays(cur.msgs,{target}):'<div class="empty">No messages</div>');
  $('#older').onclick=async()=>{ if(!cur.msgs.length) return; const r=await api('/api/timeline',{room:cur.room,before:cur.msgs[0].ts}); if(r.messages.length){cur.msgs=r.messages.concat(cur.msgs); const top=cur.msgs[r.messages.length]._id; renderRoom(); document.getElementById('m-'+top)?.scrollIntoView();} };
  $('#newer').onclick=async()=>{ if(!cur.msgs.length) return; const r=await api('/api/timeline',{room:cur.room,after:cur.msgs[cur.msgs.length-1].ts}); if(r.messages.length){cur.msgs=cur.msgs.concat(r.messages); renderRoom(); $('#left').scrollTop=$('#left').scrollHeight;} };
  $('#jump').onchange=e=>e.target.value&&openRoom(cur.room,{date:e.target.value});
  if(target) document.getElementById('m-'+target)?.scrollIntoView({block:'center'}); else $('#left').scrollTop=$('#left').scrollHeight;
}
async function openThread(id, target){
  const r=await api('/api/thread',{id}); $('#panes').classList.add('thread'); const p=$('#right'); p.hidden=false;
  p.innerHTML=`<div class="bar"><b>Thread</b><span>${r.parent?`<a class="lnk" data-room="${esc(r.parent._room)}" data-around="${esc(r.parent._id)}">show in room</a> · `:''}<a class="lnk" id="closeT">✕</a></span></div>`+
    (r.parent?msgHtml(r.parent,{inThread:true}):'<div class="empty">Thread parent not in archive</div>')+`<div class="day">${r.replies.length} replies</div>`+r.replies.map(m=>msgHtml(m,{inThread:true,target})).join('');
  $('#closeT').onclick=closeThread; if(target) document.getElementById('m-'+target)?.scrollIntoView({block:'center'});
}
function closeThread(){ $('#panes').classList.remove('thread'); $('#right').hidden=true; }
async function search(offset=0){
  const fd=new FormData($('#f')), q={offset}; for(const [k,v] of fd) if(v) q[k]=v;
  const r=await api('/api/search',q); cur=null; closeThread();
  document.querySelectorAll('.room').forEach(e=>e.classList.remove('on'));
  if(r.error){ $('#left').innerHTML=`<div class="empty">${esc(r.error)}</div>`; return; }
  const terms=[...(q.q||'').matchAll(/"([^"]+)"|(\S+)/g)].map(x=>(x[1]||x[2]).replace(/\*$/,'')).filter(t=>!t.startsWith('-'));
  const more=offset+50<r.total?`<a class="lnk" id="more">next 50 ▶</a>`:'';
  $('#left').innerHTML=`<div class="bar"><b>${r.total.toLocaleString()} results</b><span>${offset?'<a class="lnk" id="prev">◀ prev</a> ':''}${offset+1}–${Math.min(offset+50,r.total)} ${more}</span></div>`+
    (r.results.length?r.results.map(m=>msgHtml(m,{terms,room:true})).join(''):'<div class="empty">Nothing found</div>');
  $('#more')&&($('#more').onclick=()=>search(offset+50)); $('#prev')&&($('#prev').onclick=()=>search(Math.max(0,offset-50)));
  $('#left').scrollTop=0;
}
async function gotoMessage(id){
  const r=await api('/api/message',{id}); if(!r.message){alert('That message is not in the archive (other room or deleted).');return;}
  if(r.message.tmid){ await openRoom(r.message._room,{around:r.message.tmid}); openThread(r.message.tmid,id);} else openRoom(r.message._room,{around:id});
}
document.addEventListener('click',e=>{
  const t=e.target.closest('[data-room],[data-thread],[data-goto]'), img=e.target.closest('img.att');
  if(img){ $('#zoom img').src=img.src; $('#zoom').style.display='flex'; return; }
  if(!t) return; e.preventDefault();
  if(t.dataset.goto) gotoMessage(t.dataset.goto);
  else if(t.dataset.thread) openThread(t.dataset.thread,t.dataset.target);
  else if(t.dataset.around) gotoMessage(t.dataset.around);
  else openRoom(t.dataset.room);
});
document.addEventListener('error',e=>{ const i=e.target; if(i.tagName==='IMG'&&i.dataset.prev&&i.src!==i.dataset.prev){ i.src=i.dataset.prev; i.title+=' (preview only — not downloaded yet)'; } },true);
$('#zoom').onclick=()=>$('#zoom').style.display='none';
$('#f').onsubmit=e=>{e.preventDefault();search();};
loadRooms();
</script></body></html>"""


def main():
    parser = argparse.ArgumentParser(description='Browse and search the exported archive')
    parser.add_argument('configfile')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--db', default='archive.sqlite')
    parser.add_argument('--reindex', action='store_true', help='rebuild index from scratch')
    parser.add_argument('--index-only', action='store_true')
    parser.add_argument('--no-browser', action='store_true')
    args = parser.parse_args()

    config = configparser.ConfigParser()
    if not config.read(args.configfile):
        sys.exit('Cannot read config file %s' % args.configfile)
    files = config['files']
    history_dir = files['history_output_dir']
    attachments_dir = files.get('attachments_dir', './attachments/')

    db = sqlite3.connect(args.db)
    db.execute('PRAGMA journal_mode=WAL')
    build_index(db, history_dir, args.reindex)
    load_room_labels(db, files['history_statefile'])
    db.close()
    if args.index_only:
        return

    app = App(args.db, FileIndex(attachments_dir))
    server = ThreadingHTTPServer(('127.0.0.1', args.port), make_handler(app))
    url = 'http://127.0.0.1:%d/' % args.port
    print('Serving %s  (Ctrl+C to stop)' % url)
    if not args.no_browser:
        threading.Timer(0.5, webbrowser.open, (url,)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
