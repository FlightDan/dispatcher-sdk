from io import BytesIO
import json
import time
import unittest
from unittest.mock import patch

from dispatcher_sdk.agents.native_events import _OpenCodeEvents


class Activity:
    def __init__(self):
        self.phases = []
        self.sources = []

    def phase(self, source, phase, **fields):
        self.phases.append((source, phase, fields))

    def source(self, source, state, reason=None):
        self.sources.append((source, state, reason))


class OpenCodePromptScopeTests(unittest.TestCase):
    def setUp(self):
        self.activity = Activity()
        self.reader = _OpenCodeEvents(9000, 'auth', 'ses_reused', time.time() + 5, self.activity,
                                      {'dispatcher_file_write'}, prompt_part_id='prt_current')
        self.feed('server.connected')

    def feed(self, kind, **properties):
        event = {'type': kind, 'properties': properties}
        self.reader._read_events(BytesIO(b'data: ' + json.dumps(event).encode() + b'\n\n'))

    def part(self, kind, part, message, session='ses_reused', **fields):
        self.feed('message.part.updated', sessionID=session, part={
            'type': kind, 'id': part, 'messageID': message, 'sessionID': session, **fields,
        })

    def assistant(self, message, parent, *, completed=False, session='ses_reused'):
        self.feed('message.updated', sessionID=session, info={
            'id': message, 'parentID': parent, 'sessionID': session, 'role': 'assistant',
            'time': {'completed': 123} if completed else {},
        })

    def tool(self, message, part, call, status):
        self.part('tool', part, message, callID=call, tool='dispatcher_file_write',
                  state={'status': status, 'input': {'content': 'private fixture argument'}})

    def test_only_assistants_for_current_prompt_supply_tool_observations(self):
        self.part('text', 'prt_previous', 'msg_previous_user', text='private previous prompt')
        self.assistant('msg_previous', 'msg_previous_user')
        self.tool('msg_previous', 'prt_previous_tool', 'previous_call', 'pending')
        self.part('text', 'prt_current', 'msg_wrong_workspace', session='ses_other')
        self.assistant('msg_not_bound', 'msg_wrong_workspace')
        self.tool('msg_not_bound', 'prt_unbound_tool', 'unbound_call', 'running')
        self.part('text', 'prt_current', 'msg_current_user', text='private current prompt')
        self.assistant('msg_previous', 'msg_previous_user', completed=True)
        self.tool('msg_previous', 'prt_previous_tool', 'previous_call', 'error')
        self.feed('session.next.tool.input.delta', sessionID='ses_reused',
                  assistantMessageID='msg_previous', callID='previous_call', delta='private stale input')

        self.assistant('msg_current', 'msg_current_user')
        self.tool('msg_current', 'prt_current_tool', 'current_call', 'pending')
        self.feed('message.part.delta', sessionID='ses_reused', messageID='msg_current',
                  partID='prt_current_tool', field='raw', delta='private legacy input')
        self.feed('session.next.tool.input.delta', sessionID='ses_reused',
                  assistantMessageID='msg_current', callID='current_call', delta='private typed input')
        self.tool('msg_current', 'prt_current_tool', 'current_call', 'completed')
        self.assistant('msg_current', 'msg_current_user', completed=True)
        self.reader.drain_response('msg_current')
        self.reader.close()

        self.assertEqual([phase for _, phase, _ in self.activity.phases],
                         ['tool_pending', 'tool_input_delta', 'tool_input_delta', 'tool_completed'])
        self.assertEqual({fields['tool_call_id'] for _, _, fields in self.activity.phases}, {'current_call'})
        self.assertEqual({fields['message_id'] for _, _, fields in self.activity.phases}, {'msg_current'})
        self.assertEqual(self.activity.phases[1][2]['part_id'], 'prt_current_tool')
        self.assertIsNone(self.activity.phases[2][2]['part_id'])
        self.assertNotIn('private', repr(self.activity.phases))
        self.assertEqual(self.activity.sources, [('opencode', 'observed', None), ('opencode', 'closed', None)])

    def test_prior_completion_cannot_satisfy_response_drain(self):
        self.part('text', 'prt_current', 'msg_current_user')
        self.assistant('msg_previous', 'msg_previous_user', completed=True)
        with patch('dispatcher_sdk.agents.native_events._RESPONSE_DRAIN_SECONDS', 0):
            self.reader.drain_response('msg_previous')
        self.reader.close()
        self.assertEqual(self.activity.sources[-1], ('opencode', 'unknown', 'response_boundary_unconfirmed'))

    def test_missing_prompt_echo_leaves_collection_unknown(self):
        self.assistant('msg_current', 'msg_current_user', completed=True)
        self.tool('msg_current', 'prt_current_tool', 'current_call', 'completed')
        with patch('dispatcher_sdk.agents.native_events._RESPONSE_DRAIN_SECONDS', 0):
            self.reader.drain_response('msg_current')
        self.reader.close()
        self.assertEqual(self.activity.phases, [])
        self.assertEqual(self.activity.sources[-1], ('opencode', 'unknown', 'prompt_binding_unconfirmed'))
