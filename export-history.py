"""
Description:
    Download and store raw JSON history for every Rocket.Chat room the user
    can read: public channels (joined, and optionally not joined), private
    groups, discussions, teams and direct messages.

    History is fetched with cursor paging (newest -> oldest, `page_size`
    messages per request) instead of one request per room per day, and is
    written as one JSON file per room per UTC day. Existing day files are
    merged by message _id, so re-running is idempotent and also picks up
    edits.

Rate limiting:
    Rocket.Chat rate-limits REST calls per user per endpoint and reports the
    budget in X-RateLimit-Limit / -Remaining / -Reset headers. Requests are
    issued sequentially (parallel requests would only drain the same per-user
    budget faster) and the client sleeps until the reset time whenever the
    remaining budget runs low, or when the server answers 429 /
    error-too-many-requests.

Configuration:
    settings.cfg contains Rocket.Chat login information and file paths
    (see settings.cfg.EXAMPLE).

Commands:
    python export-history.py settings.cfg              # incremental update
    python export-history.py --full settings.cfg       # re-sweep everything
    python export-history.py -s 2020-01-01 -e 2021-01-01 -r settings.cfg
    python export-history.py -c pam-jam-room settings.cfg

Original author:
    Ben Willard <willardb@gmail.com> (https://github.com/willardb)
"""
import argparse
import configparser
import datetime
import json
import logging
import logging.handlers
import os
import pickle
import re
import sys
import tempfile
import time

import requests

VERSION = 1.2

DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
SHORT_DATE_FORMAT = "%Y-%m-%d"
NULL_DATE = datetime.datetime(1, 1, 1)
# Re-fetch this much before the last saved point on incremental runs. Writes
# merge by message _id, so overlap is free and guards against clock skew.
INCREMENTAL_OVERLAP = datetime.timedelta(days=1)

ROOM_TYPES = {
    # rooms.get "t" -> (state type, history endpoint)
    'c': ('channels', 'channels.history'),
    'p': ('groups', 'groups.history'),
    'd': ('ims', 'im.history'),
}
HISTORY_ENDPOINT = {state_type: ep for state_type, ep in ROOM_TYPES.values()}

logger = logging.getLogger('export-history')


#
# Helpers
#
def parse_rc_date(value):
    """Rocket.Chat REST dates are ISO strings; some payloads use {'$date': ms}."""
    if isinstance(value, dict) and '$date' in value:
        return datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=value['$date'])
    return datetime.datetime.strptime(value, DATE_FORMAT)


def to_rc_timestamp(value):
    """datetime -> Rocket.Chat timestamp with millisecond precision."""
    return value.strftime(DATE_FORMAT)[:-4] + 'Z'


def utcnow():
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)


def safe_dirname(name):
    """Make a room name usable as a directory name on Windows and POSIX."""
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', name).strip().rstrip('.')
    return name or '_'


def atomic_write_bytes(path, data):
    directory = os.path.dirname(path) or '.'
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix='.tmp-')
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(data)
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


#
# REST client
#
class RocketChatClient:
    """Minimal REST client that respects Rocket.Chat's rate limiter."""

    def __init__(self, server, min_pause, max_retries=6, timeout=120):
        self.base = server.rstrip('/')
        self.min_pause = min_pause
        self.max_retries = max_retries
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers['User-Agent'] = 'rocketchat-history-downloader/%s' % VERSION
        self._last_call = 0.0
        self.calls = 0

    def login_token(self, user_id, auth_token):
        self.session.headers.update({'X-User-Id': user_id, 'X-Auth-Token': auth_token})

    def login_password(self, user, password):
        data = self._request('POST', 'login', json={'user': user, 'password': password})
        self.login_token(data['data']['userId'], data['data']['authToken'])

    def get(self, endpoint, **params):
        return self._request('GET', endpoint, params=params)

    def _pace(self):
        wait = self._last_call + self.min_pause - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def _respect_headers(self, response):
        """Sleep until the window resets when the remaining budget is almost gone."""
        remaining = response.headers.get('X-RateLimit-Remaining')
        reset = response.headers.get('X-RateLimit-Reset')
        if remaining is None or reset is None:
            return
        try:
            remaining = int(remaining)
            reset_at = int(reset) / 1000.0  # epoch milliseconds
        except ValueError:
            return
        if remaining <= 1:
            wait = max(0.0, reset_at - time.time()) + 1
            logger.info('Rate-limit budget exhausted; sleeping %.1fs until window reset', wait)
            time.sleep(wait)

    def _rate_limit_wait(self, response, body):
        retry_after = response.headers.get('Retry-After')
        if retry_after and retry_after.isdigit():
            return int(retry_after) + 1
        reset = response.headers.get('X-RateLimit-Reset')
        if reset and reset.isdigit():
            return max(1.0, int(reset) / 1000.0 - time.time() + 1)
        match = re.search(r'wait (\d+) seconds', json.dumps(body or {}), re.IGNORECASE)
        return int(match.group(1)) + 1 if match else 60

    def _request(self, method, endpoint, **kwargs):
        url = '%s/api/v1/%s' % (self.base, endpoint)
        for attempt in range(1, self.max_retries + 1):
            self._pace()
            self.calls += 1
            try:
                response = self.session.request(method, url, timeout=self.timeout, **kwargs)
            except requests.RequestException as exc:
                self._backoff(endpoint, attempt, 'network error: %s' % exc)
                continue

            try:
                body = response.json()
            except ValueError:
                body = None

            too_many = response.status_code == 429 or (
                isinstance(body, dict) and 'too-many-requests' in str(body.get('error', '')))
            if too_many:
                wait = self._rate_limit_wait(response, body)
                logger.warning('%s rate limited; sleeping %.0fs', endpoint, wait)
                time.sleep(wait)
                continue
            if response.status_code >= 500 or body is None:
                self._backoff(endpoint, attempt, 'HTTP %s, body %r' % (
                    response.status_code, response.text[:200]))
                continue
            if response.status_code in (401, 403):
                raise RuntimeError('%s: not authorized (HTTP %s): %s' % (
                    endpoint, response.status_code, body))
            if not body.get('success', False):
                raise RuntimeError('%s failed (HTTP %s): %s' % (
                    endpoint, response.status_code, body.get('error', body)))

            self._respect_headers(response)
            return body
        raise RuntimeError('%s: giving up after %d attempts' % (endpoint, self.max_retries))

    def _backoff(self, endpoint, attempt, reason):
        if attempt >= self.max_retries:
            raise RuntimeError('%s: %s (giving up after %d attempts)' % (
                endpoint, reason, attempt))
        wait = min(300, 5 * 2 ** (attempt - 1))
        logger.warning('%s: %s; retry %d/%d in %ds',
                       endpoint, reason, attempt, self.max_retries, wait)
        time.sleep(wait)

    def paginate(self, endpoint, key, page_size=100):
        """Iterate a count/offset paginated list endpoint completely."""
        offset = 0
        while True:
            data = self.get(endpoint, count=page_size, offset=offset)
            items = data.get(key, [])
            yield from items
            offset += len(items)
            if not items or offset >= data.get('total', 0):
                return


#
# State
#
def load_state(path):
    if not os.path.isfile(path):
        logger.info('No state file at %s, it will be created', path)
        return {'_meta': {'schema_version': VERSION}}
    with open(path, 'rb') as f:
        state = pickle.load(f)
    schema = state.get('_meta', {}).get('schema_version', 1.0)
    if schema < 1.1:
        typemap = {'direct': 'ims', 'channel': 'channels'}
        for rid, room in state.items():
            if rid != '_meta':
                room['type'] = typemap.get(room['type'], room['type'])
    state['_meta'] = {'schema_version': VERSION}
    return state


def save_state(path, state):
    atomic_write_bytes(path, pickle.dumps(state))


#
# Room discovery
#
def discover_rooms(client, state, include_unjoined_public):
    """Register every readable room in state. Returns the ids seen this run."""
    seen = []

    def register(room, source):
        rtype = ROOM_TYPES.get(room.get('t'))
        if rtype is None:  # e.g. 'l' livechat rooms
            logger.debug('Skipping room %s of unsupported type %r', room['_id'], room.get('t'))
            return
        rid = room['_id']
        entry = state.get(rid)
        if entry is None:
            if room.get('t') == 'd':
                name = 'direct-' + rid  # keeps compatibility with older exports
            else:
                name = room.get('name') or room.get('fname') or rid
            entry = state[rid] = {
                'name': safe_dirname(name),
                'type': rtype[0],
                'lastsaved': NULL_DATE,
                'begintime': parse_rc_date(room['ts']).replace(
                    hour=0, minute=0, second=0, microsecond=0) if room.get('ts') else NULL_DATE,
            }
            logger.info('New room: %s (%s, %s)', entry['name'], rid, source)
        entry['lastmessage'] = parse_rc_date(room['lm']) if room.get('lm') else NULL_DATE
        entry['label'] = room.get('fname') or room.get('name') or entry['name']
        entry['source'] = source
        if rid not in seen:
            seen.append(rid)

    # rooms.get returns every room the user is subscribed to, of all types,
    # in one unpaginated call (channels, groups, DMs, discussions, teams).
    for room in client.get('rooms.get').get('update', []):
        register(room, 'subscribed')

    if include_unjoined_public:
        for room in client.paginate('channels.list', 'channels'):
            if room['_id'] not in seen:
                register(room, 'public, not joined')
    return seen


#
# History
#
def fetch_room_history(client, room_id, room_type, oldest, latest, page_size):
    """Fetch all messages with oldest <= ts <= latest, paging newest -> oldest.

    The cursor is the oldest timestamp of the previous page, requested
    inclusively, and results are de-duplicated by _id, so messages sharing a
    millisecond with the page boundary are never skipped.
    """
    endpoint = HISTORY_ENDPOINT[room_type]
    messages = {}
    cursor = latest
    while True:
        params = {'roomId': room_id, 'count': page_size, 'inclusive': 'true',
                  'latest': to_rc_timestamp(cursor)}
        if oldest is not None:
            params['oldest'] = to_rc_timestamp(oldest)
        page = client.get(endpoint, **params).get('messages', [])
        new = [m for m in page if m['_id'] not in messages]
        for message in new:
            messages[message['_id']] = message
        logger.debug('%s page: %d returned, %d new, total %d',
                     room_id, len(page), len(new), len(messages))
        if not new:
            if len(page) >= page_size:
                logger.error('Room %s: >= %d messages share timestamp %s; increase '
                             'page_size and re-run with --full', room_id, page_size, cursor)
            return list(messages.values())
        cursor = min(parse_rc_date(m['ts']) for m in new)


LEGACY_DAY_FILE = re.compile(r'^(\d{4}-\d{2}-\d{2})-.+\.json$')


def migrate_legacy_files(room_dir):
    """Fold old '<YYYY-MM-DD>-<room>.json' files into '<YYYY-MM-DD>.json'."""
    if not os.path.isdir(room_dir):
        return
    for filename in sorted(os.listdir(room_dir)):
        match = LEGACY_DAY_FILE.match(filename)
        if not match:
            continue
        legacy_path = os.path.join(room_dir, filename)
        with open(legacy_path, 'r', encoding='utf-8') as f:
            legacy = json.load(f).get('messages', [])
        # existing canonical copies win; legacy only fills in what is missing
        canonical = os.path.join(room_dir, match.group(1) + '.json')
        existing = set()
        if os.path.isfile(canonical):
            with open(canonical, 'r', encoding='utf-8') as f:
                existing = {m['_id'] for m in json.load(f).get('messages', [])}
        write_day_files(room_dir, [m for m in legacy if m['_id'] not in existing])
        os.remove(legacy_path)
        logger.info('    migrated legacy file %s', filename)


def write_day_files(room_dir, messages):
    """Merge messages into <room_dir>/<YYYY-MM-DD>.json. Returns (days, new)."""
    by_day = {}
    for message in messages:
        by_day.setdefault(message['ts'][:10], []).append(message)

    added_total = 0
    for day, day_messages in sorted(by_day.items()):
        path = os.path.join(room_dir, day + '.json')
        merged = {}
        if os.path.isfile(path):
            with open(path, 'r', encoding='utf-8') as f:
                for message in json.load(f).get('messages', []):
                    merged[message['_id']] = message
        before = set(merged)
        changed = False
        for message in day_messages:
            if merged.get(message['_id']) != message:
                merged[message['_id']] = message  # newer copy wins (edits, reactions)
                changed = True
        added_total += len(set(merged) - before)
        if changed:
            ordered = sorted(merged.values(), key=lambda m: m['ts'], reverse=True)
            payload = json.dumps({'messages': ordered, 'success': True},
                                 ensure_ascii=False, separators=(',', ':'))
            atomic_write_bytes(path, payload.encode('utf-8'))
    return len(by_day), added_total


#
# Main
#
def setup_logging(log_file):
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    fh = logging.handlers.RotatingFileHandler(
        log_file, maxBytes=20 * 1024 * 1024, backupCount=3, encoding='utf-8')
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(formatter)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(formatter)
    logger.addHandler(fh)
    logger.addHandler(ch)


def parse_args():
    parser = argparse.ArgumentParser(description='Export Rocket.Chat history as JSON.')
    parser.add_argument('configfile', help='Location of configuration file')
    parser.add_argument('-s', '--datestart',
                        help='UTC start date, e.g. 2016-01-01 (implied T00:00:00.000Z)')
    parser.add_argument('-e', '--dateend',
                        help='UTC end date, e.g. 2016-01-01 (implied T23:59:59.999Z). '
                             'Default: now')
    parser.add_argument('-r', '--readonlystate', action='store_true',
                        help='Do not create or update the history state file')
    parser.add_argument('-c', '--channel', '--channel-id', dest='channel',
                        help='Only export this room (room _id or name)')
    parser.add_argument('--full', action='store_true',
                        help='Ignore saved progress and re-sweep every room from its '
                             'beginning (repairs gaps; merges by message id)')
    return parser.parse_args()


def main():
    args = parse_args()
    config = configparser.ConfigParser()
    if not config.read(args.configfile):
        sys.exit('Cannot read config file %s' % args.configfile)
    api = config['rc-api']
    files = config['files']

    output_dir = files['history_output_dir']
    state_file = files['history_statefile']
    setup_logging(files.get('log_file', 'export-history.log'))

    page_size = api.getint('page_size', fallback=1000)
    min_pause = api.getfloat('pause_seconds', fallback=0.5)
    include_unjoined = api.getboolean('include_unjoined_public_channels', fallback=True)

    start_time = (datetime.datetime.strptime(args.datestart, SHORT_DATE_FORMAT)
                  if args.datestart else None)
    end_time = (datetime.datetime.strptime(args.dateend, SHORT_DATE_FORMAT)
                .replace(hour=23, minute=59, second=59, microsecond=999000)
                if args.dateend else utcnow())

    logger.info('BEGIN export (v%s) up to %s UTC', VERSION, end_time)
    state = load_state(state_file)

    client = RocketChatClient(api['server'], min_pause)
    if api.get('user_id') and api.get('auth_token'):
        client.login_token(api['user_id'], api['auth_token'])
    elif api.get('user') and api.get('auth_token'):
        # older configs put the user id in `user` next to auth_token
        client.login_token(api['user'], api['auth_token'])
    elif api.get('user') and api.get('pass'):
        client.login_password(api['user'], api['pass'])
    else:
        sys.exit('Configure either user_id + auth_token, or user + pass')

    room_ids = discover_rooms(client, state, include_unjoined)
    logger.info('Discovered %d readable rooms', len(room_ids))

    if args.channel:
        room_ids = [rid for rid in room_ids
                    if args.channel in (rid, state[rid]['name'], state[rid].get('label'))]
        if not room_ids:
            sys.exit('Room %r not found among readable rooms' % args.channel)

    totals = {'rooms': 0, 'messages': 0, 'new': 0, 'failed': []}
    for index, rid in enumerate(room_ids, 1):
        room = state[rid]
        if start_time is not None:
            oldest = max(start_time, room['begintime'])
        elif args.full or room['lastsaved'] == NULL_DATE:
            oldest = None  # from the very beginning
        else:
            oldest = room['lastsaved'] - INCREMENTAL_OVERLAP

        logger.info('[%d/%d] %s (%s) from %s', index, len(room_ids), room['label'], rid,
                    oldest or 'beginning')
        try:
            migrate_legacy_files(os.path.join(output_dir, room['name']))
            messages = fetch_room_history(client, rid, room['type'], oldest, end_time,
                                          page_size)
            days, added = write_day_files(os.path.join(output_dir, room['name']), messages)
        except Exception:  # keep going with the other rooms
            logger.exception('Room %s (%s) failed; its progress is not advanced',
                             room['label'], rid)
            totals['failed'].append(room['label'])
            continue

        logger.info('    %d messages over %d days, %d new', len(messages), days, added)
        totals['rooms'] += 1
        totals['messages'] += len(messages)
        totals['new'] += added
        # Only advance progress if this run's range connects to what was already
        # saved; a -s window in the middle of history must not hide older gaps.
        if start_time is None or start_time <= room['begintime'] \
                or start_time <= room['lastsaved']:
            room['lastsaved'] = max(room['lastsaved'], end_time)
        if not args.readonlystate:
            save_state(state_file, state)  # per room, so an interrupted run resumes

    logger.info('END export: %d rooms, %d messages fetched, %d new, %d API calls',
                totals['rooms'], totals['messages'], totals['new'], client.calls)
    if totals['failed']:
        logger.error('Rooms that failed: %s', ', '.join(totals['failed']))
        sys.exit(1)


if __name__ == '__main__':
    main()
