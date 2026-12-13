"""
Description:
    Download all attachments found in the JSON history files that were
    previously exported using export-history.py. This script will traverse
    all JSON files, extract attachment information, and download complete
    files from the Rocket.Chat server.

Dependencies:
    rocketchat_API - Python API wrapper for Rocket.Chat
        https://github.com/jadolg/rocketchat_API
        (pipenv install rocketchat_API)

Configuration:
    settings.cfg contains Rocket.Chat login information and file paths

Commands:
    pipenv run python download-attachments.py settings.cfg
    pipenv run python download-attachments.py settings.cfg --dry-run
    pipenv run python download-attachments.py settings.cfg --skip-existing

Notes:
    - Attachments are organized by room and date in the attachments/ subdirectory
    - File metadata is stored in a JSON index for tracking purposes
    - Skips files that are already downloaded (unless --overwrite is specified)

Author:
    Generated for Rocket.Chat attachment management
"""
import datetime
import json
import os
import logging
import argparse
import configparser
from pathlib import Path
from urllib.parse import urljoin, urlparse
import requests
from time import sleep


#
# Initialize stuff
#
VERSION = 1.0
DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


#
# Functions
#
def setup_logging(log_file='download-attachments.log'):
    """Configure logging for the script"""
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)
    
    # File handler
    fh = logging.FileHandler(log_file)
    fh.setLevel(logging.DEBUG)
    
    # Console handler
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    
    # Formatter
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    fh.setFormatter(formatter)
    ch.setFormatter(formatter)
    
    logger.addHandler(fh)
    logger.addHandler(ch)
    
    return logger


def get_attachment_download_url(base_url, attachment):
    """
    Extract and construct the full download URL from attachment object.
    Returns the full URL or None if not found.
    """
    if not attachment.get('title_link'):
        return None
    
    title_link = attachment['title_link']
    # If it's already a full URL, return it
    if title_link.startswith('http'):
        return title_link
    
    # Otherwise, join it with the base server URL
    return urljoin(base_url, title_link)


def get_filename_from_attachment(attachment):
    """Extract filename from attachment object"""
    # Try title first
    if attachment.get('title'):
        return attachment['title'].replace('/', '_').replace('\\', '_')
    
    # Try name field
    if attachment.get('name'):
        return attachment['name'].replace('/', '_').replace('\\', '_')
    
    # Fallback to file ID
    if attachment.get('_id'):
        return attachment['_id']
    
    return 'unknown_file'


def create_output_structure(base_dir, room_name):
    """Create directory structure for attachments"""
    room_dir = os.path.join(base_dir, room_name)
    os.makedirs(room_dir, exist_ok=True)
    return room_dir


def download_file(url, file_path, session, logger, timeout=30):
    """
    Download a file from URL and save to file_path.
    Returns True if successful, False otherwise.
    """
    try:
        response = session.get(url, timeout=timeout, stream=True)
        response.raise_for_status()
        
        # Create parent directories if needed
        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        
        # Write file in chunks
        with open(file_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        
        logger.info(f'Downloaded: {file_path}')
        return True
        
    except requests.exceptions.RequestException as e:
        logger.error(f'Failed to download {url}: {str(e)}')
        return False
    except IOError as e:
        logger.error(f'Failed to save {file_path}: {str(e)}')
        return False


def process_message(message, room_name, attachments_dir, session, logger, stats):
    """Process a single message and download its attachments"""
    if 'attachments' not in message or not message['attachments']:
        return
    
    for attachment in message['attachments']:
        download_url = get_attachment_download_url(session.base_url, attachment)
        if not download_url:
            logger.warning(f"No download URL found for attachment in message {message.get('_id')}")
            stats['skipped'] += 1
            continue
        
        # Create filename with timestamp to avoid collisions
        base_filename = get_filename_from_attachment(attachment)
        # Add message ID and timestamp to ensure uniqueness
        msg_timestamp = message.get('ts', 'unknown').replace(':', '-').replace('T', '_').replace('Z', '')
        unique_filename = f"{msg_timestamp}_{base_filename}"
        
        file_path = os.path.join(attachments_dir, room_name, unique_filename)
        
        # Skip if file already exists (unless overwrite is enabled)
        if os.path.exists(file_path) and not session.overwrite:
            logger.debug(f'Skipping existing file: {file_path}')
            stats['skipped'] += 1
            continue
        
        # Download the file
        if download_file(download_url, file_path, session.requests_session, logger):
            stats['downloaded'] += 1
            
            # Store metadata
            metadata = {
                'message_id': message.get('_id'),
                'room': room_name,
                'timestamp': message.get('ts'),
                'username': message.get('u', {}).get('username'),
                'original_filename': get_filename_from_attachment(attachment),
                'download_url': download_url,
                'saved_path': file_path,
                'file_size': os.path.getsize(file_path) if os.path.exists(file_path) else 0
            }
            
            if not hasattr(session, 'metadata_list'):
                session.metadata_list = []
            session.metadata_list.append(metadata)
        else:
            stats['failed'] += 1


def process_json_file(json_file, room_name, attachments_dir, session, logger, stats):
    """Process a single JSON history file"""
    try:
        with open(json_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        if 'messages' not in data:
            logger.warning(f'No messages found in {json_file}')
            return
        
        for message in data['messages']:
            process_message(message, room_name, attachments_dir, session, logger, stats)
            
    except json.JSONDecodeError as e:
        logger.error(f'Failed to parse JSON file {json_file}: {str(e)}')
    except IOError as e:
        logger.error(f'Failed to read file {json_file}: {str(e)}')


def process_history_directory(history_dir, attachments_dir, session, logger, dry_run=False):
    """Recursively process all JSON files in the history directory"""
    stats = {
        'files_processed': 0,
        'downloaded': 0,
        'skipped': 0,
        'failed': 0
    }
    
    history_path = Path(history_dir)
    
    # Find all JSON files
    json_files = list(history_path.rglob('*.json'))
    logger.info(f'Found {len(json_files)} JSON files to process')
    
    for json_file in json_files:
        # Extract room name from directory structure
        # Assuming structure: history-files/room-name/date-roomname.json
        room_name = json_file.parent.name
        
        logger.info(f'Processing: {room_name} - {json_file.name}')
        
        if not dry_run:
            process_json_file(str(json_file), room_name, attachments_dir, session, logger, stats)
        
        stats['files_processed'] += 1
    
    return stats


def save_metadata_index(attachments_dir, metadata_list, logger):
    """Save metadata index of downloaded attachments"""
    index_file = os.path.join(attachments_dir, '_attachment_index.json')
    
    try:
        with open(index_file, 'w', encoding='utf-8') as f:
            json.dump(metadata_list, f, indent=2)
        logger.info(f'Metadata index saved to {index_file}')
    except IOError as e:
        logger.error(f'Failed to save metadata index: {str(e)}')


def main():
    """Main execution function"""
    # Parse arguments
    argparser_main = argparse.ArgumentParser(
        description='Download attachments from Rocket.Chat history files')
    argparser_main.add_argument('configfile',
                                help='Location of configuration file')
    argparser_main.add_argument('-d', '--dry-run',
                                action='store_true',
                                help='Run without downloading (test mode)')
    argparser_main.add_argument('-o', '--overwrite',
                                action='store_true',
                                help='Overwrite existing files')
    argparser_main.add_argument('--skip-existing',
                                action='store_true',
                                help='Skip files that already exist')
    
    args = argparser_main.parse_args()
    
    # Setup logging
    logger = setup_logging()
    
    logger.info('=' * 80)
    logger.info(f'Rocket.Chat Attachment Downloader v{VERSION}')
    logger.info('=' * 80)
    
    # Read configuration
    config_main = configparser.ConfigParser()
    config_main.read(args.configfile)
    
    history_dir = config_main['files']['history_output_dir']
    server_url = config_main['rc-api']['server']
    
    # Create attachments directory
    attachments_base_dir = os.path.join(os.path.dirname(history_dir), 'attachments')
    os.makedirs(attachments_base_dir, exist_ok=True)
    
    logger.info(f'History directory: {history_dir}')
    logger.info(f'Attachments directory: {attachments_base_dir}')
    logger.info(f'Server URL: {server_url}')
    
    if args.dry_run:
        logger.info('DRY RUN MODE - No files will be downloaded')
    
    # Create a session object to hold configuration
    class Session:
        def __init__(self):
            self.base_url = server_url
            self.overwrite = args.overwrite
            self.requests_session = requests.Session()
            self.metadata_list = []
    
    session = Session()
    
    # Process all history files
    stats = process_history_directory(history_dir, attachments_base_dir, session, logger, args.dry_run)
    
    # Save metadata index
    if not args.dry_run and session.metadata_list:
        save_metadata_index(attachments_base_dir, session.metadata_list, logger)
    
    # Print summary
    logger.info('=' * 80)
    logger.info('DOWNLOAD SUMMARY')
    logger.info('=' * 80)
    logger.info(f'JSON Files Processed: {stats["files_processed"]}')
    logger.info(f'Attachments Downloaded: {stats["downloaded"]}')
    logger.info(f'Attachments Skipped: {stats["skipped"]}')
    logger.info(f'Attachments Failed: {stats["failed"]}')
    logger.info(f'Total Attachments Found: {stats["downloaded"] + stats["skipped"] + stats["failed"]}')
    logger.info('=' * 80)


if __name__ == '__main__':
    main()
