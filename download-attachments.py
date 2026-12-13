"""
Description:
    Download every uploaded file (images, PDFs, spreadsheets, ...) referenced
    by the JSON history exported with export-history.py.

    Files are found from each message's `files` / `file` fields (and, for
    anything else, attachment links that point at /file-upload/), de-duplicated
    by file id and saved as

        <attachments_dir>/<room>/<YYYY-MM-DD>_<fileid>_<name>

    An index (<attachments_dir>/_index.jsonl) maps every file id to its room,
    message, author, timestamp and saved path.

    Downloads are resumable: completed files are skipped, partial downloads
    are written to *.part and renamed only when finished.

Politeness:
    /file-upload/ is not covered by the REST API rate limiter, but bulk
    downloading is still load on the server. A small fixed thread pool
    (`download_workers`, default 4) is used, and any HTTP 429 / 503 response
    makes every worker back off (honouring Retry-After).

Commands:
    python download-attachments.py settings.cfg
    python download-attachments.py --dry-run settings.cfg
    python download-attachments.py --thumbnails settings.cfg   # also thumbnails
    python download-attachments.py -c pam-jam-room settings.cfg
"""
import argparse
import concurrent.futures
import configparser
import json
import logging
import mimetypes
import os
import re
import sys
import threading
import time
from pathlib import Path
from urllib.parse import quote, unquote, urlparse

import requests

VERSION = 2.0
logger = logging.getLogger('download-attachments')


def safe_filename(name, max_len=120):
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', name).strip().rstrip('.')
    if len(name) > max_len:
        stem, dot, ext = name.rpartition('.')
        name = (stem[:max_len - len(ext) - 1] + '.' + ext) if dot and len(ext) < 10 \
            else name[:max_len]
    return name or 'file'


def file_upload_ref(url):
    """'/file-upload/<id>/<name>' (absolute or relative) -> (id, name) or None."""
    if not url:
        return None
    path = urlparse(url).path
    match = re.match(r'^/file-upload/([^/]+)/(.+)$', path)
    if not match:
        return None
    return match.group(1), unquote(match.group(2))


def files_in_message(message, include_thumbnails):
    """Yield (file_id, name, size, mime, quoted) for every upload in a message.

    quoted=True means the file belongs to another message that this one quotes.
    """
    seen = set()
    image_names = set()
    main = message.get('file')
    entries = message.get('files') or ([main] if main else [])
    for entry in entries:
        if not entry or not entry.get('_id'):
            continue
        # Rocket.Chat stores an auto-generated thumbnail as an extra image
        # entry right after the original, with the same name.
        if (entry.get('type') or '').startswith('image/'):
            is_thumb = entry.get('typeGroup') == 'thumb' or entry.get('name') in image_names
            image_names.add(entry.get('name'))
            if is_thumb and not include_thumbnails:
                continue
        seen.add(entry['_id'])
        yield entry['_id'], entry.get('name') or entry['_id'], entry.get('size'), entry.get('type'), False

    def walk(attachments, quoted=False):
        # quoted messages ("reply with quote") nest their own attachments
        for attachment in attachments or []:
            if not isinstance(attachment, dict):
                continue
            inner = quoted or bool(attachment.get('message_link'))
            yield attachment, inner
            yield from walk(attachment.get('attachments'), inner)

    for attachment, quoted in walk(message.get('attachments')):
        for key in ('title_link', 'image_url', 'video_url', 'audio_url'):
            ref = file_upload_ref(attachment.get(key))
            if ref and ref[0] not in seen:
                if key == 'image_url' and not include_thumbnails and seen:
                    continue  # image_url of an upload usually points to its thumbnail
                seen.add(ref[0])
                yield ref[0], ref[1], None, None, quoted


def collect(history_dir, attachments_dir, room_filter, include_thumbnails):
    """Scan history files and build the list of download jobs (deduped by id)."""
    jobs = {}
    history = Path(history_dir)
    for json_file in sorted(history.rglob('*.json')):
        room = json_file.parent.name
        if room_filter and room != room_filter:
            continue
        try:
            with open(json_file, 'r', encoding='utf-8') as f:
                messages = json.load(f).get('messages', [])
        except (OSError, ValueError) as exc:
            logger.error('Cannot read %s: %s', json_file, exc)
            continue
        for message in messages:
            for file_id, name, size, mime, quoted in files_in_message(message,
                                                                      include_thumbnails):
                # a file is stored with the message that posted it; a quote only
                # claims it when the original message is not in the archive
                if file_id in jobs and (quoted or not jobs[file_id]['quoted']):
                    continue
                filename = '%s_%s_%s' % (message['ts'][:10], file_id, safe_filename(name))
                if mime and not os.path.splitext(name)[1]:
                    filename += mimetypes.guess_extension(mime) or ''
                jobs[file_id] = {
                    'file_id': file_id,
                    'quoted': quoted,
                    'name': name,
                    'size': size,
                    'room': room,
                    'message_id': message.get('_id'),
                    'thread_id': message.get('tmid'),
                    'ts': message.get('ts'),
                    'username': (message.get('u') or {}).get('username'),
                    'path': os.path.join(attachments_dir, room, filename),
                }
    return list(jobs.values())


class Downloader:
    def __init__(self, server, headers, workers, timeout=300, max_retries=5):
        self.server = server.rstrip('/')
        self.headers = headers
        self.workers = workers
        self.timeout = timeout
        self.max_retries = max_retries
        self.local = threading.local()
        self.pause_until = 0.0
        self.lock = threading.Lock()

    def session(self):
        if not hasattr(self.local, 'session'):
            s = requests.Session()
            s.headers.update(self.headers)
            s.headers['User-Agent'] = 'rocketchat-history-downloader/%s' % VERSION
            self.local.session = s
        return self.local.session

    def _wait_for_global_pause(self):
        while True:
            with self.lock:
                wait = self.pause_until - time.time()
            if wait <= 0:
                return
            time.sleep(min(wait, 5))

    def _pause_everyone(self, seconds):
        with self.lock:
            self.pause_until = max(self.pause_until, time.time() + seconds)

    def fetch(self, job):
        """Returns 'downloaded', 'skipped', 'missing' or 'failed'."""
        path = job['path']
        if os.path.isfile(path) and os.path.getsize(path) > 0 \
                and (not job['size'] or os.path.getsize(path) == job['size']):
            return 'skipped'
        url = '%s/file-upload/%s/%s' % (self.server, job['file_id'], quote(job['name']))
        part = path + '.part'
        os.makedirs(os.path.dirname(path), exist_ok=True)
        for attempt in range(1, self.max_retries + 1):
            self._wait_for_global_pause()
            try:
                with self.session().get(url, timeout=self.timeout, stream=True) as response:
                    if response.status_code in (429, 503):
                        retry_after = response.headers.get('Retry-After', '')
                        wait = int(retry_after) if retry_after.isdigit() else 30 * attempt
                        logger.warning('HTTP %s from server, all workers pausing %ds',
                                       response.status_code, wait)
                        self._pause_everyone(wait)
                        continue
                    if response.status_code == 404:
                        logger.warning('Missing on server (404): %s [%s]', job['name'],
                                       job['file_id'])
                        return 'missing'
                    if response.status_code in (401, 403):
                        logger.error('Not authorized (%s) for %s', response.status_code, url)
                        return 'failed'
                    response.raise_for_status()
                    with open(part, 'wb') as f:
                        for chunk in response.iter_content(chunk_size=256 * 1024):
                            f.write(chunk)
                os.replace(part, path)
                return 'downloaded'
            except (requests.RequestException, OSError) as exc:
                wait = min(120, 5 * 2 ** (attempt - 1))
                logger.warning('%s (attempt %d/%d): %s; retrying in %ds',
                               job['name'], attempt, self.max_retries, exc, wait)
                time.sleep(wait)
        if os.path.exists(part):
            os.remove(part)
        logger.error('Giving up on %s [%s]', job['name'], job['file_id'])
        return 'failed'


def setup_logging(log_file):
    logger.setLevel(logging.DEBUG)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    fh = logging.FileHandler(log_file, encoding='utf-8')
    fh.setLevel(logging.DEBUG)
    fh.setFormatter(formatter)
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(formatter)
    logger.addHandler(fh)
    logger.addHandler(ch)


def main():
    parser = argparse.ArgumentParser(description='Download attachments from exported history')
    parser.add_argument('configfile', help='Location of configuration file')
    parser.add_argument('-d', '--dry-run', action='store_true',
                        help='Only list what would be downloaded')
    parser.add_argument('-c', '--channel', help='Only this room (directory name)')
    parser.add_argument('--thumbnails', action='store_true',
                        help='Also download server-generated image thumbnails')
    parser.add_argument('-w', '--workers', type=int,
                        help='Parallel downloads (overrides download_workers)')
    args = parser.parse_args()

    config = configparser.ConfigParser()
    if not config.read(args.configfile):
        sys.exit('Cannot read config file %s' % args.configfile)
    files = config['files']
    api = config['rc-api']
    setup_logging(files.get('attachments_log_file', 'download-attachments.log'))

    history_dir = files['history_output_dir']
    attachments_dir = files.get('attachments_dir', './attachments/')
    workers = args.workers or api.getint('download_workers', fallback=4)

    headers = {}
    user_id = api.get('user_id') or api.get('user')
    if user_id and api.get('auth_token'):
        headers = {'X-User-Id': user_id, 'X-Auth-Token': api['auth_token']}
    else:
        logger.warning('No user_id/auth_token configured: downloads will fail if the '
                       'server protects uploaded files')

    jobs = collect(history_dir, attachments_dir, args.channel, args.thumbnails)
    known = sum(j['size'] or 0 for j in jobs)
    logger.info('%d unique files referenced (%.1f GB known size, sizes missing for %d)',
                len(jobs), known / 1e9, sum(1 for j in jobs if not j['size']))

    if args.dry_run:
        for job in jobs[:20]:
            logger.info('  %s -> %s', job['name'], job['path'])
        return

    os.makedirs(attachments_dir, exist_ok=True)
    downloader = Downloader(api['server'], headers, workers)
    stats = {'downloaded': 0, 'skipped': 0, 'missing': 0, 'failed': 0}
    index_path = os.path.join(attachments_dir, '_index.jsonl')
    with open(index_path, 'w', encoding='utf-8') as index, \
            concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(downloader.fetch, job): job for job in jobs}
        for done, future in enumerate(concurrent.futures.as_completed(futures), 1):
            job = futures[future]
            try:
                result = future.result()
            except Exception:
                logger.exception('Unexpected error for %s', job['file_id'])
                result = 'failed'
            stats[result] += 1
            if result in ('downloaded', 'skipped'):
                index.write(json.dumps(dict(job, path=os.path.relpath(
                    job['path'], attachments_dir)), ensure_ascii=False) + '\n')
            if done % 500 == 0 or done == len(jobs):
                logger.info('%d/%d  %s', done, len(jobs), stats)

    logger.info('DONE: %s', stats)
    if stats['failed']:
        logger.error('%d files failed; re-run to retry them', stats['failed'])
        sys.exit(1)


if __name__ == '__main__':
    main()
