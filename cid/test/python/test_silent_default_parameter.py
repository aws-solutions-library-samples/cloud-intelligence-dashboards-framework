""" Unit tests for view parameters with silentDefault (cid/common.py)

A parameter with silentDefault takes that value without asking, unless the user
passes it on the command line. Command line parameters are stored with dashes and,
when not global, with the view prefix, so the lookup must use the same name.
"""
import types
from unittest.mock import patch

from cid.common import Cid
from cid.utils import IsolatedParameters, set_parameters

PREFIX = 'view-my_view-'


def _resolve(param, cli=None, key='devops_agent_months'):
    cid = Cid.__new__(Cid)
    cid.base = types.SimpleNamespace(account_id='123456789012')
    with IsolatedParameters(), patch('cid.utils.isatty', return_value=False):
        set_parameters(cli or {}, all_yes=True)
        return cid.get_template_parameters({key: param}, param_prefix=PREFIX)[key]


GLOBAL = {'silentDefault': '6', 'global': True}
LOCAL = {'silentDefault': '6'}


def test_global_uses_silent_default():
    assert _resolve(GLOBAL) == '6'


def test_global_cli_override_with_underscores_in_name():
    assert _resolve(GLOBAL, {'devops-agent-months': '12'}) == '12'


def test_global_cli_override_given_with_underscores():
    assert _resolve(GLOBAL, {'devops_agent_months': '12'}) == '12'


def test_global_empty_cli_value_falls_back_to_silent_default():
    assert _resolve(GLOBAL, {'devops-agent-months': ''}) == '6'


def test_local_uses_silent_default():
    assert _resolve(LOCAL) == '6'


def test_local_cli_override_uses_view_prefix():
    assert _resolve(LOCAL, {PREFIX + 'devops-agent-months': '12'}) == '12'


def test_local_ignores_unprefixed_cli_value():
    assert _resolve(LOCAL, {'devops-agent-months': '12'}) == '6'


def test_value_wins_over_cli_and_silent_default():
    assert _resolve({'value': '3', 'silentDefault': '6', 'global': True}, {'devops-agent-months': '12'}) == '3'
