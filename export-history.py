"""
Description:
    Download and store raw JSON channel history for joined standard
    channels and direct messages. Specify start and/or end date bounds
    or use defaults of room creation and yesterday (respectively)

Dependencies:
    pipenv install
        rocketchat_API - Python API wrapper for Rocket.Chat
            https://github.com/jadolg/rocketchat_API
            (pipenv install rocketchat_API)

    Actual Rocket.Chat API
        https://rocket.chat/docs/developer-guides/rest-api/channels/history/

Configuration:
    settings.cfg contains Rocket.Chat login information and file paths

Commands:
    pipenv run python export-history.py settings.cfg
    pipenv run python export-history.py -s 2000-01-01 -e 2018-01-01 -r settings.cfg
    etc

Notes:
    None

Author:
    Ben Willard <willardb@gmail.com> (https://github.com/willardb)
"""
import datetime
import pickle
import os
import logging
import pprint
import argparse
import configparser
import re
from time import sleep
from rocketchat_API.rocketchat import RocketChat



#
# Initialize stuff
#
VERSION = 1.1

DATE_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
SHORT_DATE_FORMAT = "%Y-%m-%d"
ONE_DAY = datetime.timedelta(days=1)
TODAY = datetime.datetime.today()
YESTERDAY = TODAY - ONE_DAY
NULL_DATE = datetime.datetime(1, 1, 1, 0, 0, 0, 0)


#
# Functions
#
def get_rocketchat_timestamp(in_date):
    """Take in a date and return it converted to a Rocket.Chat timestamp"""
    s = in_date.strftime(DATE_FORMAT)
    return s[:-4] + 'Z'


def parse_json_response(response, logger, context_description):
    """Ensure the API response contains JSON. Logs context for easier debugging."""
    try:
        return response.json()
    except Exception as exc:
        logger.error('%s response could not be decoded as JSON (status %s): %s',
                     context_description,
                     response.status_code,
                     (response.text or '<empty response>').strip())
        raise


def assemble_state(state_array, room_json, room_type):
    """Build the state_array that tracks what needs to be saved"""
    for channel in room_json[room_type]:
        if channel['_id'] not in state_array:
            state_array[channel['_id']] = {
                'name': channel['name'] if 'name' in channel else 'direct-'+channel['_id'],
                'type': room_type,
                'lastsaved': NULL_DATE,
                'begintime': (datetime
                              .datetime
                              .strptime(channel['ts'], DATE_FORMAT)
                              .replace(hour=0, minute=0, second=0, microsecond=0))
            }
        # Channels without messages don't have a lm field
        if channel.get('lm'):
            lm = datetime.datetime.strptime(channel['lm'], DATE_FORMAT)
        else:
            lm = NULL_DATE
        state_array[channel['_id']]['lastmessage'] = lm


def upgrade_state_schema(state_array, old_schema_version, logger):
    """Modify the datain the saved state file as needed for new versions"""
    cur_schema_version = old_schema_version
    logger.info('State schema version of '
                + str(old_schema_version)
                + ' is less than current version of '
                + str(VERSION))
    if cur_schema_version < 1.1:
        logger.info('Upgrading ' + str(cur_schema_version) + ' to 1.1...')
        # 1.0->1.1 update values for 'type' key
        t_typemap = {'direct': 'ims', 'channel': 'channels'}
        for t_id in state_array:
            state_array[t_id]['type'] = t_typemap[state_array[t_id]['type']]
        state_array['_meta'] = {'schema_version': 1.1}
        logger.info('Finished ' + str(cur_schema_version) + ' to 1.1...')
        cur_schema_version = state_array['_meta']['schema_version']
        logger.debug('\n' + pprint.pformat(state_array))


#
# Main
#
def main():
    """Main export process"""
    # args
    argparser_main = argparse.ArgumentParser()
    argparser_main.add_argument('configfile',
                                help='Location of configuration file')
    argparser_main.add_argument('-s', '--datestart',
                                help='Datetime to use for global starting point ' + \
                                'e.g. 2016-01-01 (implied T00:00:00.000Z)')
    argparser_main.add_argument('-e', '--dateend',
                                help='Datetime to use for global ending point ' + \
                                'e.g. 2016-01-01 (implied T23:59:59.999Z)')
    argparser_main.add_argument('-r', '--readonlystate',
                                help='Do not create or update history state file.',
                                action="store_true")
    argparser_main.add_argument('-c', '--channel-id',
                                help='Restrict exports to this specific channel _id',
                                dest='channel_id')
    args = argparser_main.parse_args()

    start_time = (datetime
                  .datetime
                  .strptime(args.datestart,
                            SHORT_DATE_FORMAT)
                  .replace(hour=0,
                           minute=0,
                           second=0,
                           microsecond=0) if args.datestart else None)

    end_time = (datetime
                .datetime
                .strptime(args.dateend,
                          SHORT_DATE_FORMAT)
                .replace(hour=23,
                         minute=59,
                         second=59,
                         microsecond=999999) if args.dateend \
                         else YESTERDAY.replace(hour=23,
                                                minute=59,
                                                second=59,
                                                microsecond=999999))


    # config
    config_main = configparser.ConfigParser()
    config_main.read(args.configfile)

    polite_pause = int(config_main['rc-api']['pause_seconds'])
    count_max = int(config_main['rc-api']['max_msg_count_per_day'])
    output_dir = config_main['files']['history_output_dir']
    state_file = config_main['files']['history_statefile']

    rc_user = config_main['rc-api'].get('user')
    rc_pass = config_main['rc-api'].get('pass')
    rc_user_id = config_main['rc-api'].get('user_id')
    rc_auth_token = config_main['rc-api'].get('auth_token')
    rc_server = config_main['rc-api']['server']


    # logging
    logger = logging.getLogger('export-history')
    logger.setLevel(logging.DEBUG)

    fh = logging.FileHandler('export-history.log')
    fh.setLevel(logging.DEBUG)

    ch = logging.StreamHandler()
    ch.setLevel(logging.DEBUG)

    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    fh.setFormatter(formatter)
    ch.setFormatter(formatter)

    logger.addHandler(fh)
    logger.addHandler(ch)
    logger.propagate = False
    
    room_state = {}
    channel_filter = args.channel_id

    logger.info('BEGIN execution at %s', str(datetime.datetime.today()))
    logger.debug('Command line arguments: %s', pprint.pformat(args))

    if args.readonlystate:
        logger.info('Running in readonly state mode. No state file updates.')

    if os.path.isfile(state_file):
        logger.debug('LOAD state from %s', state_file)
        sf = open(state_file, 'rb')
        room_state = pickle.load(sf)
        sf.close()
        logger.debug('\n%s', pprint.pformat(room_state))
        schema_version = 1.0 if '_meta' not in room_state else room_state['_meta']['schema_version']
        if schema_version < VERSION:
            upgrade_state_schema(room_state, schema_version, logger)

    else:
        logger.debug('No state file at %s, so state will be created', state_file)
        room_state = {'_meta': {'schema_version': VERSION}}


    logger.debug('Initialize rocket.chat API connection')
    auth_kwargs = {'server_url': rc_server}
    token_login = False
    if rc_user_id and rc_auth_token:
        auth_kwargs['user_id'] = rc_user_id
        auth_kwargs['auth_token'] = rc_auth_token
        token_login = True
    elif rc_user and rc_pass:
        auth_kwargs['user'] = rc_user
        auth_kwargs['password'] = rc_pass
    else:
        raise ValueError('Either (user + pass) or (user_id + auth_token) must be configured')
    if token_login:
        logger.debug('Using auth token credentials for Rocket.Chat connection')
    logger.debug('RocketChat init args: %s', {k: v if k != 'auth_token' else '***' for k, v in auth_kwargs.items()})
    rocket = RocketChat(**auth_kwargs)
    logger.debug('RocketChat object created, testing connection...')
    sleep(polite_pause)

    logger.debug('LOAD / UPDATE room state')
    assemble_state(room_state,
                   parse_json_response(rocket.channels_list_joined(), logger, 'channels_list_joined'),
                   'channels')
    sleep(polite_pause)

    assemble_state(room_state,
                   parse_json_response(rocket.im_list(), logger, 'im_list'),
                   'ims')
    sleep(polite_pause)

    assemble_state(room_state,
                   parse_json_response(rocket.groups_list(), logger, 'groups_list'),
                   'groups')
    sleep(polite_pause)


    available_channels = [cid for cid in room_state if cid != '_meta']
    logger.info('Discovered %d channels:', len(available_channels))
    for cid in available_channels:
        logger.info('  - %s (%s)', room_state[cid]['name'], cid)
    if channel_filter:
        logger.info('Channel filter active: %s', channel_filter)
        if channel_filter not in available_channels:
            logger.warning('Requested channel_id %s not found; no rooms will be exported',
                           channel_filter)

    for channel_id in available_channels:
        if channel_filter and channel_id != channel_filter:
            logger.debug('Skipping channel %s because it does not match filter %s',
                         channel_id, channel_filter)
            continue

        channel_data = room_state[channel_id]
        logger.info('------------------------')
        logger.info('Processing room: ' + channel_id + ' - ' + channel_data['name'])

        logger.debug('Global start time: %s', str(start_time))
        logger.debug('Global end time: %s', str(end_time))
        logger.debug('Room start ts: %s', str(channel_data['begintime']))
        logger.debug('Last message: %s', str(channel_data['lastmessage']))
        logger.debug('Last saved: %s ', str(channel_data['lastsaved']))

        if start_time is not None:
            # use globally specified start time but if the start time
            # is before the channel existed, fast-forward to its creation
            t_oldest = channel_data['begintime'] if channel_data['begintime'] > start_time \
            else start_time
        elif channel_data['lastsaved'] != NULL_DATE:
            # no global override for start time, so use a tick after
            # the last saved date if it exists
            t_oldest = channel_data['lastsaved'] + datetime.timedelta(microseconds=1)
        else:
            # nothing specified at all so use the beginning time of the channel
            t_oldest = channel_data['begintime']

        t_latest = NULL_DATE

        if (t_oldest < end_time) and (t_oldest < channel_data['lastmessage']):
            logger.info('Grabbing messages since '
                        + str(t_oldest)
                        + ' through '
                        + str(end_time))
        else:
            logger.info('Nothing to grab between '
                        + str(t_oldest)
                        + ' through '
                        + str(end_time))

        while (t_oldest < end_time) and (t_oldest < channel_data['lastmessage']):
            logger.info('')
            t_latest = t_oldest + ONE_DAY - datetime.timedelta(microseconds=1)
            logger.info('start: %s', get_rocketchat_timestamp(t_oldest))

            history_data_obj = {}
            retry_flag = True
            retry_count = 0
            max_retries = 3
            retry_wait_seconds = 60

            while retry_flag:
                retry_count += 1
                logger.debug('invoking API to get messages (attempt %d)', retry_count)
                try:
                    if channel_data['type'] == 'channels':
                        history_data_obj = rocket.channels_history(
                            channel_id,
                            count=count_max,
                            inclusive='true',
                            latest=get_rocketchat_timestamp(t_latest),
                            oldest=get_rocketchat_timestamp(t_oldest))
                    elif channel_data['type'] == 'ims':
                        history_data_obj = rocket.im_history(
                            channel_id,
                            count=count_max,
                            inclusive='true',
                            latest=get_rocketchat_timestamp(t_latest),
                            oldest=get_rocketchat_timestamp(t_oldest))
                    elif channel_data['type'] == 'groups':
                        history_data_obj = rocket.groups_history(
                            channel_id,
                            count=count_max,
                            inclusive='true',
                            latest=get_rocketchat_timestamp(t_latest),
                            oldest=get_rocketchat_timestamp(t_oldest))

                    history_data = history_data_obj.json()
                    history_data_text = history_data_obj.text
                except Exception as exc:
                    # Handle JSON decode errors and other response parsing issues
                    logger.error('Error parsing API response (attempt %d/%d): %s',
                                retry_count, max_retries, str(exc))
                    if retry_count < max_retries:
                        logger.warning('Retrying in %d seconds...', retry_wait_seconds)
                        sleep(retry_wait_seconds)
                        continue
                    else:
                        raise Exception('Failed to get valid response after %d attempts: %s'
                                       % (max_retries, str(exc)))

                if not history_data['success']:
                    error_text = history_data['error']
                    logger.error('Error response from API endpoint: %s', error_text)
                    if 'error-too-many-requests' in error_text:
                        seconds_search = re.search(r'must wait (\d+) seconds',
                                                   error_text,
                                                   re.IGNORECASE)
                        if seconds_search:
                            seconds_to_wait = int(seconds_search.group(1))
                            if seconds_to_wait < 300:
                                polite_pause += seconds_to_wait \
                                if seconds_to_wait < polite_pause \
                                else polite_pause
                                logger.error('Attempting handle API rate limit error by \
                                             sleeping for %d and updating polite_pause \
                                             to %d for the duration of this execution',
                                             seconds_to_wait, polite_pause)
                                sleep(seconds_to_wait)
                            else:
                                raise Exception('Unresonable amount of time to wait '
                                                + 'for API rate limit')
                        else:
                            raise Exception('Can not parse too-many-requests error message')
                    else:
                        raise Exception('Untrapped error response from history API: '
                                        + '{error_text}'
                                        .format(error_text=error_text))
                else:
                    retry_flag = False


            num_messages = len(history_data['messages'])
            logger.info('Messages found: %s', str(num_messages))

            if num_messages > 0:
                channel_dir = os.path.join(output_dir, channel_data['name'])
                os.makedirs(channel_dir, exist_ok=True)
                file_path = os.path.join(channel_dir, 
                                        t_oldest.strftime('%Y-%m-%d') + '.json')
                with open(file_path, 'wb') as f:
                    f.write(history_data_text.encode('utf-8').strip())
            elif num_messages > count_max:
                logger.error('Too many messages for this room today. SKIPPING.')

            logger.info('end: %s', get_rocketchat_timestamp(t_latest))
            logger.info('')
            t_oldest += ONE_DAY
            sleep(polite_pause)

            logger.info('------------------------\n')

        # I am changing what 'lastsaved' means here. It used to denote the
        # last time a file was actually saved to disk for this channel
        # but I think it is more useful if it represents the maximum time for
        # which the channel has been checked. this will reduce lots
        # of unnecessary day checks if a channel is dormant for a while and then
        # suddenly has a message in it. This is only helpful if the
        # history export script is run on a periodic basis.
        room_state[channel_id]['lastsaved'] = end_time

    if not args.readonlystate:
        logger.debug('UPDATE state file')
        logger.debug('\n%s', pprint.pformat(room_state))
        sf = open(state_file, 'wb')
        pickle.dump(room_state, sf)
        sf.close()
    else:
        logger.debug('Running in readonly state mode: SKIP updating state file')

    logger.info('END execution at %s\n------------------------\n\n',
                str(datetime.datetime.today()))

if __name__ == "__main__":
    main()
