""" Tests for the Data Collection (dc-*) helpers and read-only commands. No AWS calls. """
import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from cid.common import Cid
from cid.data_collection import (
    DEPLOYED, NOT_DEPLOYED, NEW_IN_LATEST,
    build_catalog, format_banner, load_template, module_id_from_include,
    module_rows, parse_version, version_key,
)

TEMPLATE_V1 = """
AWSTemplateFormatVersion: '2010-09-09'
Description: CID Data Collection Stack v3.14.12 - AWS Solution SO9011
Metadata:
  AWS::CloudFormation::Interface:
    ParameterLabels:
      IncludeTAModule:
        default: 'Include AWS Trusted Advisor Data Collection Module'
  CidModules:
    trusted-advisor: {include: IncludeTAModule, support-plan: business}
    inventory:       {include: IncludeInventoryCollectorModule}
    rds:             {include: IncludeRDSModule, requires: [inventory]}
Parameters:
  IncludeTAModule: {Type: String, Default: 'no', Description: Collects Trusted Advisor}
  IncludeInventoryCollectorModule: {Type: String, Default: 'no', Description: Inventory}
  IncludeRDSModule: {Type: String, Default: 'no', Description: RDS}
  Schedule: {Type: String, Default: 'rate(14 days)'}
Conditions:
  DeployTAModule: !Equals [ !Ref IncludeTAModule, "yes" ]
  DeployInventoryCollectorModule: !Equals [ !Ref IncludeInventoryCollectorModule, "yes" ]
  DeployRDSModule: !Equals [ !Ref IncludeRDSModule, "yes" ]
  DeployPricingModule: !Or [ !Condition DeployInventoryCollectorModule, !Condition DeployRDSModule ]
Resources:
  TrustedAdvisorModule:
    Type: AWS::CloudFormation::Stack
    Condition: DeployTAModule
    Properties:
      TemplateURL: !Sub "https://${CFNSourceBucket}.s3.${AWS::URLSuffix}/cfn/data-collection/v3.14.12/module-trusted-advisor.yaml"
  InventoryCollectorModule:
    Type: AWS::CloudFormation::Stack
    Condition: DeployInventoryCollectorModule
    Properties:
      TemplateURL: !Sub "https://${CFNSourceBucket}.s3.${AWS::URLSuffix}/cfn/data-collection/v3.14.12/module-inventory.yaml"
  PricingModule:
    Type: AWS::CloudFormation::Stack
    Condition: DeployPricingModule
    Properties:
      TemplateURL: !Sub "https://${CFNSourceBucket}.s3.${AWS::URLSuffix}/cfn/data-collection/v3.14.12/module-pricing.yaml"
  RDSModule:
    Type: AWS::CloudFormation::Stack
    Condition: DeployRDSModule
    Properties:
      TemplateURL: !Sub "https://${CFNSourceBucket}.s3.${AWS::URLSuffix}/cfn/data-collection/v3.14.12/module-rds.yaml"
"""

# A newer release adds a module; an older release had no CidModules block at all.
TEMPLATE_V2 = TEMPLATE_V1.replace('v3.14.12', 'v3.15.0').replace(
    "    rds:             {include: IncludeRDSModule, requires: [inventory]}\n",
    "    rds:             {include: IncludeRDSModule, requires: [inventory]}\n"
    "    backup:          {include: IncludeBackupModule}\n",
).replace(
    "  Schedule:",
    "  IncludeBackupModule: {Type: String, Default: 'no', Description: Backup}\n  Schedule:",
).replace(
    "  DeployPricingModule:",
    '  DeployBackupModule: !Equals [ !Ref IncludeBackupModule, "yes" ]\n  DeployPricingModule:',
) + """  BackupModule:
    Type: AWS::CloudFormation::Stack
    Condition: DeployBackupModule
    Properties:
      TemplateURL: !Sub "https://${CFNSourceBucket}.s3.${AWS::URLSuffix}/cfn/data-collection/v3.15.0/module-backup.yaml"
"""

TEMPLATE_LEGACY = '\n'.join(
    line for line in TEMPLATE_V1.splitlines()
    if 'CidModules' not in line and '{include:' not in line
)

DC_REPO_TEMPLATE = Path(os.environ.get(
    'CID_DC_TEMPLATE',
    Path(__file__).resolve().parents[4] / 'cloud-intelligence-dashboards-data-collection/data-collection/deploy/deploy-data-collection.yaml',
))


@pytest.mark.parametrize('text, expected', [
    ('CID Data Collection Stack v3.14.12 - AWS Solution SO9011', 'v3.14.12'),
    ('.../cfn/data-collection/v3.15.0/module-x.yaml', 'v3.15.0'),
    ('no version here', None),
    (None, None),
])
def test_parse_version(text, expected):
    assert parse_version(text) == expected


def test_version_key_orders_numerically():
    assert version_key('v3.14.12') > version_key('v3.9.99')
    assert version_key('garbage') < version_key('v0.0.1')


@pytest.mark.parametrize('param, expected', [
    ('IncludeHealthEventsModule', 'health-events'),
    ('IncludeTAModule', 'ta'),
    ('IncludeAWSFeedsModule', 'aws-feeds'),
    ('IncludeRDSUtilizationModule', 'rds-utilization'),
    ('IncludeECSChargebackModule', 'ecs-chargeback'),
])
def test_module_id_fallback(param, expected):
    assert module_id_from_include(param) == expected


def test_build_catalog_from_cidmodules():
    catalog = build_catalog(load_template(TEMPLATE_V1))
    assert list(catalog) == ['inventory', 'rds', 'trusted-advisor']
    ta = catalog['trusted-advisor']
    assert ta['include'] == 'IncludeTAModule'
    assert ta['label'] == 'AWS Trusted Advisor Data Collection'
    assert ta['support_plan'] == 'business'
    assert ta['stack'] == 'TrustedAdvisorModule'
    assert ta['template'] == 'module-trusted-advisor.yaml'
    assert catalog['rds']['requires'] == ['inventory']
    # PricingModule has no Include parameter of its own, so it is not a selectable module
    assert all(info['stack'] != 'PricingModule' for info in catalog.values())


def test_build_catalog_falls_back_to_conventions():
    catalog = build_catalog(load_template(TEMPLATE_LEGACY))
    assert set(catalog) == {'ta', 'inventory-collector', 'rds'}
    assert catalog['ta']['stack'] == 'TrustedAdvisorModule'
    assert catalog['rds']['requires'] == []


def test_module_rows_states():
    latest = build_catalog(load_template(TEMPLATE_V2))
    deployed = build_catalog(load_template(TEMPLATE_V1))
    params = {'IncludeTAModule': 'yes', 'IncludeInventoryCollectorModule': 'no', 'IncludeRDSModule': 'no'}
    rows = {row['id']: row for row in module_rows(latest, deployed, params, {'TrustedAdvisorModule': 'UPDATE_COMPLETE'})}
    assert rows['trusted-advisor']['state'] == DEPLOYED
    assert rows['trusted-advisor']['stack_status'] == 'UPDATE_COMPLETE'
    assert rows['inventory']['state'] == NOT_DEPLOYED
    assert rows['inventory']['stack_status'] is None
    assert rows['backup']['state'] == NEW_IN_LATEST


def test_module_rows_match_on_include_param_across_id_schemes():
    """ deployed template predates CidModules (fallback ids), latest has catalog ids: no duplicates """
    latest = build_catalog(load_template(TEMPLATE_V2))
    deployed = build_catalog(load_template(TEMPLATE_LEGACY))
    assert 'ta' in deployed and 'trusted-advisor' in latest
    rows = module_rows(latest, deployed, {'IncludeTAModule': 'yes'}, {'TrustedAdvisorModule': 'CREATE_COMPLETE'})
    ids = [row['id'] for row in rows]
    assert len(ids) == len(set(ids)) == 4
    by_id = {row['id']: row for row in rows}
    assert by_id['trusted-advisor']['state'] == DEPLOYED
    assert by_id['trusted-advisor']['stack_status'] == 'CREATE_COMPLETE'
    assert by_id['backup']['state'] == NEW_IN_LATEST


def test_display_label():
    from cid.data_collection import display_label
    assert display_label('Include AWS Backup Collection Module') == 'AWS Backup Collection'
    assert display_label(None, 'Collects Reference data for other modules') == 'Collects Reference data for other modules'


def test_module_rows_without_stack():
    latest = build_catalog(load_template(TEMPLATE_V2))
    rows = module_rows(latest, {}, {}, {})
    assert {row['state'] for row in rows} == {NOT_DEPLOYED}


def test_format_banner():
    assert 'update available' in format_banner('CID-DC', 'v3.14.12', 'v3.15.0')
    assert 'up to date' in format_banner('CID-DC', 'v3.15.0', 'v3.15.0')
    assert 'not deployed' in format_banner(None, None, 'v3.15.0')


@pytest.mark.skipif(not DC_REPO_TEMPLATE.is_file(), reason='data-collection repo not checked out next to this repo')
def test_real_template_has_complete_catalog():
    template = load_template(DC_REPO_TEMPLATE.read_text(encoding='utf-8'))
    catalog = build_catalog(template)
    includes = {name for name in template['Parameters'] if name.startswith('Include') and name.endswith('Module')}
    assert {info['include'] for info in catalog.values()} == includes
    assert all(info['stack'] for info in catalog.values()), 'every module must map to a nested stack'
    if 'CidModules' in template.get('Metadata', {}):
        assert set(catalog) == set(template['Metadata']['CidModules'])


# ---------------------------------------------------------------------------
# Command flows with mocked CloudFormation
# ---------------------------------------------------------------------------

def _mock_cid(stacks, template_body=TEMPLATE_V1, nested=None):
    cid = Cid.__new__(Cid)  # skip plugin loading
    cid.base = MagicMock()
    cid.base.session.region_name = 'us-east-1'
    client = MagicMock()
    client.exceptions.ClientError = Exception

    def describe_stacks(StackName):  # pylint: disable=invalid-name
        for stack in stacks:
            if stack['StackName'] == StackName:
                return {'Stacks': [stack]}
        raise Exception(f'Stack with id {StackName} does not exist')  # pylint: disable=broad-exception-raised
    client.describe_stacks.side_effect = describe_stacks
    client.get_template.return_value = {'TemplateBody': template_body}

    def paginator(name):
        pager = MagicMock()
        if name == 'describe_stacks':
            pager.paginate.return_value = [{'Stacks': stacks}]
        else:
            pager.paginate.return_value = [{'StackResourceSummaries': [
                {'LogicalResourceId': lid, 'ResourceType': 'AWS::CloudFormation::Stack', 'ResourceStatus': status}
                for lid, status in (nested or {}).items()
            ]}]
        return pager
    client.get_paginator.side_effect = paginator
    cid._clients = {}
    cfn = MagicMock()
    cfn.client = client
    return cid, cfn


def _stack(name='CID-DC', version='v3.14.12', **params):
    return {
        'StackName': name, 'StackId': f'arn:aws:cloudformation:us-east-1:123456789012:stack/{name}/x',
        'StackStatus': 'UPDATE_COMPLETE',
        'Description': f'CID Data Collection Stack {version} - AWS Solution SO9011',
        'Parameters': [{'ParameterKey': k, 'ParameterValue': v} for k, v in params.items()],
    }


def _run_inventory(cid, cfn, latest=TEMPLATE_V2):
    with patch.object(Cid, 'cfn', cfn, create=True), \
         patch.object(Cid, '_dc_latest_template', lambda self: load_template(latest)):
        return cid._dc_inventory()


def test_inventory_finds_default_stack():
    cid, cfn = _mock_cid([_stack(IncludeTAModule='yes', IncludeInventoryCollectorModule='no', IncludeRDSModule='no')],
                         nested={'TrustedAdvisorModule': 'CREATE_COMPLETE'})
    state = _run_inventory(cid, cfn)
    assert state['stack_name'] == 'CID-DC'
    assert state['deployed_version'] == 'v3.14.12'
    assert state['latest_version'] == 'v3.15.0'
    rows = {row['id']: row['state'] for row in state['rows']}
    assert rows == {'trusted-advisor': DEPLOYED, 'inventory': NOT_DEPLOYED, 'rds': NOT_DEPLOYED, 'backup': NEW_IN_LATEST}


def test_inventory_finds_renamed_stack_by_description():
    cid, cfn = _mock_cid([_stack(name='my-dc', IncludeTAModule='no'), {'StackName': 'other', 'Description': 'x'}])
    state = _run_inventory(cid, cfn)
    assert state['stack_name'] == 'my-dc'


def test_inventory_ignores_nested_stacks():
    nested = _stack(name='CID-DC-TrustedAdvisorModule-ABC')
    nested['ParentId'] = 'arn:parent'
    cid, cfn = _mock_cid([nested])
    state = _run_inventory(cid, cfn)
    assert state['stack_name'] is None
    assert {row['state'] for row in state['rows']} == {NOT_DEPLOYED}


def test_hoisted_command_decorator_still_wraps_existing_commands():
    for name in ('deploy', 'update', 'create_agent', 'dc_status', 'dc_list'):
        assert hasattr(getattr(Cid, name), '__wrapped__'), name
