""" Unit tests for the cross-account (hub-and-spoke) mode: --athena-profile

QuickSight, IAM, CFN and Organizations stay in the base (QuickSight) account.
Athena, Glue and S3 use the session of the AWS profile given in --athena-profile.
"""
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ProfileNotFound

from cid.base import CidBase
from cid.common import Cid
from cid.exceptions import CidCritical
from cid.helpers import Datasource
from cid.utils import IsolatedParameters, set_parameters

BASE_ACCOUNT = '111111111111'
DATA_ACCOUNT = '222222222222'
CONSUMER_ROLE = f'arn:aws:iam::{DATA_ACCOUNT}:role/qs-consumer'


def make_base(account_id, name):
    session = MagicMock(name=f'{name}-session')
    session.region_name = 'eu-central-1'
    session.get_partition_for_region.return_value = 'aws'
    base = CidBase(session=session)
    base.awsIdentity = {'Account': account_id, 'Arn': f'arn:aws:sts::{account_id}:assumed-role/{name}/user'}
    return base


def make_cid(cross_account=False):
    cid = Cid.__new__(Cid)  # skip plugin loading and login
    cid.resources = {}
    cid._clients = {}
    cid.base = make_base(BASE_ACCOUNT, 'hub')
    if cross_account:
        cid._data_account = make_base(DATA_ACCOUNT, 'spoke')
    return cid


def make_datasource(athena_parameters, status='CREATION_SUCCESSFUL', type_='ATHENA'):
    return Datasource({
        'DataSourceId': 'ds',
        'Type': type_,
        'Status': status,
        'DataSourceParameters': {'AthenaParameters': athena_parameters} if athena_parameters is not None else {},
    })


GOOD_DATASOURCE = {'WorkGroup': 'wg', 'ConsumerAccountRoleArn': CONSUMER_ROLE}


# --- session routing ---------------------------------------------------------

def test_without_profile_everything_uses_base_account():
    cid = make_cid()
    assert cid.data_account is cid.base
    assert not cid.is_cross_account
    assert cid.athena.session is cid.base.session
    assert cid.glue.session is cid.base.session
    assert cid.s3.session is cid.base.session


def test_with_profile_data_plane_uses_data_account():
    cid = make_cid(cross_account=True)
    assert cid.is_cross_account
    data_session = cid._data_account.session
    assert cid.athena.session is data_session
    assert cid.glue.session is data_session
    assert cid.s3.session is data_session
    # control plane stays in the QuickSight account
    assert cid.iam.session is cid.base.session
    assert cid.cfn.session is cid.base.session
    assert cid.organizations.session is cid.base.session


def test_profile_of_same_account_is_not_cross_account():
    cid = make_cid()
    cid._data_account = make_base(BASE_ACCOUNT, 'same')
    assert not cid.is_cross_account


# --- data account login ------------------------------------------------------

def test_login_uses_named_profile_and_base_region():
    cid = make_cid()
    with patch('cid.common.Boto3Session') as session_cls, \
         patch.object(CidBase, 'awsIdentity', new={'Account': DATA_ACCOUNT, 'Arn': f'arn:aws:sts::{DATA_ACCOUNT}:assumed-role/x/y'}):
        data_account = cid._login_data_account('spoke-profile')
        assert data_account.account_id == DATA_ACCOUNT
    session_cls.assert_called_once_with(profile_name='spoke-profile', region_name='eu-central-1')


def test_unknown_profile_becomes_cid_critical():
    cid = make_cid()
    with patch('cid.common.Boto3Session', side_effect=ProfileNotFound(profile='nope')):
        with pytest.raises(CidCritical, match='not found'):
            cid._login_data_account('nope')


def test_profile_without_credentials_becomes_cid_critical():
    cid = make_cid()
    with patch('cid.common.Boto3Session'), \
         patch.object(CidBase, 'account_id', new_callable=lambda: property(lambda self: (_ for _ in ()).throw(CidCritical('Authentication error')))):
        with pytest.raises(CidCritical, match='Cannot get credentials of --athena-profile'):
            cid._login_data_account('spoke-profile')


def test_profile_is_rejected_in_lambda(monkeypatch):
    cid = make_cid()
    with patch('cid.common.utils.exec_env', return_value={'terminal': 'lambda', 'shell': 'lambda', 'os': 'Linux'}), \
         patch('cid.common.Boto3Session') as session_cls:
        with pytest.raises(CidCritical, match='Lambda'):
            cid._login_data_account('spoke-profile')
    session_cls.assert_not_called()


# --- saved parameters --------------------------------------------------------

def test_profile_is_not_saved_in_cid_parameters():
    cid = make_cid(cross_account=True)
    controller = MagicMock()
    cid.__dict__['parameters_controller'] = controller  # override cached_property
    with IsolatedParameters(), patch('cid.common.logger'):  # logger.trace only exists after set_cid_logger
        set_parameters({'dashboard-id': 'cudos-v5', 'athena-profile': 'spoke', 'athena-workgroup': 'wg'})
        cid.dump_default_parameters()
    dumped = controller.dump_parameters.call_args.args[0]
    assert 'athena-profile' not in dumped
    assert dumped['dashboard-id'] == 'cudos-v5'


def test_stored_connection_parameters_are_not_loaded():
    cid = make_cid(cross_account=True)
    controller = MagicMock()
    controller.load_parameters.return_value = {'athena-profile': 'old', 'athena-workgroup': 'old-wg', 'timezone': 'Europe/Berlin'}
    cid.__dict__['parameters_controller'] = controller
    with IsolatedParameters(), patch('cid.common.set_defaults') as set_defaults:
        set_parameters({'dashboard-id': 'cudos-v5'})
        cid.load_default_parameters()
    set_defaults.assert_called_once_with({'timezone': 'Europe/Berlin'})


# --- deploy preflight --------------------------------------------------------

def test_deploy_requires_datasource_id_before_anything_else():
    cid = make_cid(cross_account=True)
    cid.__dict__['qs'] = MagicMock()
    cid.ensure_subscription = MagicMock()
    with IsolatedParameters():
        with pytest.raises(CidCritical, match='--quicksight-datasource-id'):
            cid._deploy('cudos-v5')
    cid.ensure_subscription.assert_not_called()
    cid.qs.describe_data_source.assert_not_called()


def test_deploy_rejects_unreadable_datasource_before_anything_else():
    cid = make_cid(cross_account=True)
    cid.__dict__['qs'] = MagicMock()
    cid.qs.describe_data_source.side_effect = Exception('AccessDenied')
    cid.ensure_subscription = MagicMock()
    with IsolatedParameters():
        set_parameters({'quicksight-datasource-id': 'ds'})
        with pytest.raises(CidCritical, match='Cannot read QuickSight DataSource'):
            cid._deploy('cudos-v5')
    cid.ensure_subscription.assert_not_called()


def test_deploy_without_profile_rejects_cross_account_datasource_before_anything_else():
    cid = make_cid()  # --athena-profile forgotten
    cid.__dict__['qs'] = MagicMock()
    cid.qs.describe_data_source.return_value = make_datasource(GOOD_DATASOURCE)
    cid.__dict__['athena'] = MagicMock()
    cid.ensure_subscription = MagicMock()
    with IsolatedParameters():
        set_parameters({'quicksight-datasource-id': 'ds'})
        with pytest.raises(CidCritical, match='--athena-profile'):
            cid._deploy('cudos-v5')
    cid.ensure_subscription.assert_not_called()
    assert not cid.athena.method_calls


def test_deploy_without_profile_and_missing_datasource_continues():
    cid = make_cid()
    cid.__dict__['qs'] = MagicMock()
    cid.qs.describe_data_source.side_effect = Exception('ResourceNotFoundException')
    cid.ensure_subscription = MagicMock(side_effect=RuntimeError('reached'))
    with IsolatedParameters():
        set_parameters({'quicksight-datasource-id': 'new-ds'})
        with pytest.raises(RuntimeError, match='reached'):
            cid._deploy('cudos-v5')


# --- datasource validation ---------------------------------------------------

def test_cross_account_datasource_is_accepted():
    cid = make_cid(cross_account=True)
    with IsolatedParameters():
        set_parameters({'athena-workgroup': 'wg'})
        cid.check_datasource_account(make_datasource(GOOD_DATASOURCE))


@pytest.mark.parametrize('datasource, message', [
    (make_datasource(None), 'Cannot read the Athena parameters'),
    (make_datasource(GOOD_DATASOURCE, status='CREATION_FAILED'), 'healthy Athena'),
    (make_datasource(GOOD_DATASOURCE, status='UPDATE_FAILED'), 'healthy Athena'),
    (make_datasource(GOOD_DATASOURCE, status='UPDATE_IN_PROGRESS'), 'healthy Athena'),
    (make_datasource(GOOD_DATASOURCE, status='DELETED'), 'healthy Athena'),
    (make_datasource(GOOD_DATASOURCE, status=None), 'healthy Athena'),
    (make_datasource({'ConsumerAccountRoleArn': CONSUMER_ROLE}), 'no Athena workgroup'),
    (make_datasource({'WorkGroup': 'wg', 'ConsumerAccountRoleArn': f'arn:aws-cn:iam::{DATA_ACCOUNT}:role/x'}), 'partition'),
    (make_datasource(GOOD_DATASOURCE, type_='S3'), 'healthy Athena'),
    (make_datasource({'WorkGroup': 'wg'}), 'does not query the data account'),
    (make_datasource({'WorkGroup': 'wg', 'ConsumerAccountRoleArn': f'arn:aws:iam::{BASE_ACCOUNT}:role/x'}), 'does not query the data account'),
    (make_datasource({'WorkGroup': 'wg', 'ConsumerAccountRoleArn': f'arn:aws:iam::{DATA_ACCOUNT}:user/x'}), 'does not query the data account'),
])
def test_bad_cross_account_datasource_is_rejected(datasource, message):
    cid = make_cid(cross_account=True)
    with IsolatedParameters():
        with pytest.raises(CidCritical, match=message):
            cid.check_datasource_account(datasource)


def test_cross_account_datasource_with_other_workgroup_is_rejected():
    cid = make_cid(cross_account=True)
    with IsolatedParameters():
        set_parameters({'athena-workgroup': 'other'})
        with pytest.raises(CidCritical, match='same workgroup'):
            cid.check_datasource_account(make_datasource(GOOD_DATASOURCE))


def test_forgotten_profile_with_cross_account_datasource_is_rejected():
    cid = make_cid()  # no --athena-profile
    with IsolatedParameters():
        with pytest.raises(CidCritical, match='--athena-profile'):
            cid.check_datasource_account(make_datasource(GOOD_DATASOURCE))


def test_same_account_datasource_without_profile_is_accepted():
    cid = make_cid()
    with IsolatedParameters():
        cid.check_datasource_account(make_datasource({'WorkGroup': 'primary'}))
        cid.check_datasource_account(make_datasource({}))  # AccessDenied fallback in same-account mode


# --- unsupported paths -------------------------------------------------------

def test_create_datasource_is_refused_in_cross_account_mode():
    cid = make_cid(cross_account=True)
    with pytest.raises(CidCritical, match='--quicksight-datasource-id'):
        cid.create_datasource('CID-CMD-Athena')


def test_missing_crawler_is_refused_in_cross_account_mode():
    cid = make_cid(cross_account=True)
    glue = MagicMock()
    glue.client.exceptions.EntityNotFoundException = type('EntityNotFoundException', (Exception,), {})
    glue.get_crawler.side_effect = glue.client.exceptions.EntityNotFoundException()
    cid.__dict__['glue'] = glue
    cid.__dict__['iam'] = MagicMock()
    with pytest.raises(CidCritical, match='crawler'):
        cid.create_or_update_crawler(crawler_name='x', location='s3://bucket/prefix/')
    glue.create_or_update_crawler.assert_not_called()
    assert not cid.iam.method_calls


def test_existing_crawler_is_left_alone_in_cross_account_mode():
    cid = make_cid(cross_account=True)
    glue = MagicMock()
    cid.__dict__['glue'] = glue
    cid.__dict__['iam'] = MagicMock()
    cid.create_or_update_crawler(crawler_name='x', location='s3://bucket/prefix/')
    glue.create_or_update_crawler.assert_not_called()
    assert not cid.iam.method_calls


def test_cur_table_is_refused_in_cross_account_mode():
    cid = make_cid(cross_account=True)
    cid.__dict__['s3'] = MagicMock()
    with IsolatedParameters():
        with pytest.raises(CidCritical, match='CUR table'):
            cid.create_cur_table.__wrapped__(cid)
    assert not cid.s3.method_calls


def test_teardown_keeps_cross_account_datasource():
    cid = make_cid()
    cid.__dict__['qs'] = MagicMock()
    cid.__dict__['iam'] = MagicMock()
    cid.qs.dashboards = {}
    cid.qs.datasources = {'CID-CMD-Athena': make_datasource(GOOD_DATASOURCE)}
    with IsolatedParameters():
        set_parameters({'confirm': 'yes'})
        cid.teardown.__wrapped__(cid)
    cid.qs.delete_data_source.assert_not_called()


def test_cross_account_preflight_binds_datasource_workgroup():
    cid = make_cid(cross_account=True)
    cid.__dict__['qs'] = MagicMock()
    cid.qs.describe_data_source.return_value = make_datasource(GOOD_DATASOURCE)
    athena = MagicMock()
    cid.__dict__['athena'] = athena
    cid.ensure_subscription = MagicMock(side_effect=RuntimeError('reached'))
    with IsolatedParameters():
        set_parameters({'quicksight-datasource-id': 'ds'})
        with pytest.raises(RuntimeError, match='reached'):
            cid._deploy('cudos-v5')
        from cid.utils import get_parameters
        assert get_parameters().get('athena-workgroup') == 'wg'
    assert athena.WorkGroup == 'wg'
    assert not athena.method_calls  # no query, no workgroup creation


def test_crawler_backed_view_checks_crawler_before_any_change():
    cid = make_cid(cross_account=True)
    cid._visited_views = []
    athena = MagicMock()
    athena._metadata = {}
    cid.__dict__['athena'] = athena
    glue = MagicMock()
    glue.client.exceptions.EntityNotFoundException = type('EntityNotFoundException', (Exception,), {})
    glue.get_crawler.side_effect = glue.client.exceptions.EntityNotFoundException()
    cid.__dict__['glue'] = glue
    cid.get_definition = MagicMock(return_value={'crawler': 'cid-crawler', 'type': 'Glue_Table', 'data': '{}'})
    with IsolatedParameters(), patch('cid.common.logger'):
        with pytest.raises(CidCritical, match='crawler'):
            cid.create_or_update_view('some_table')
    assert [c[0] for c in glue.method_calls] == ['get_crawler']
    assert not athena.method_calls


def test_teardown_keeps_role_of_retained_datasource():
    cid = make_cid()
    cid.__dict__['qs'] = MagicMock()
    cid.__dict__['iam'] = MagicMock()
    cid.qs.dashboards = {}
    cid.qs.datasources = {'CID-CMD-Athena': make_datasource({
        **GOOD_DATASOURCE, 'RoleArn': f'arn:aws:iam::{BASE_ACCOUNT}:role/CidCmdQuickSightDataSourceRole'})}
    with IsolatedParameters():
        set_parameters({'confirm': 'yes'})
        cid.teardown.__wrapped__(cid)
    cid.iam.ensure_role_does_not_exist.assert_called_once_with('CidCmdCurCrawlerRole')
    cid.qs.delete_data_source.assert_not_called()
