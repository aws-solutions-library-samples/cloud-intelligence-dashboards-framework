""" Data Collection commands: dc-status / dc-list (read-only, phase 1).

Mixed into :class:`cid.common.Cid`. The CloudFormation template
(``deploy-data-collection.yaml`` from the data-collection repo) is the baseline and
the driver: these commands read the deployed stack and the published template, and
later phases only compute parameters and run stack updates. They never generate or
edit templates.

The module catalog comes from the template's ``Metadata.CidModules`` block. For
template versions released before that block existed, it falls back to naming
conventions (``Include<X>Module`` parameters).

Design: sandbox/data-collection-cli/design.md
"""
import re
import logging

import yaml
import requests

from cid.command import command
from cid.utils import get_parameter, get_parameters, cid_print
from cid.exceptions import CidCritical

logger = logging.getLogger(__name__)

DEFAULT_STACK_NAME = 'CID-DC'
DEFAULT_CFN_SOURCE_BUCKET = 'aws-managed-cost-intelligence-dashboards'
STACK_DESCRIPTION_PREFIX = 'CID Data Collection Stack'
LATEST_TEMPLATE_KEY = 'cfn/data-collection/deploy-data-collection.yaml'
VERSION_RE = re.compile(r'\bv(\d+)\.(\d+)\.(\d+)\b')

DEPLOYED = 'deployed'
NOT_DEPLOYED = 'not deployed'
NEW_IN_LATEST = 'new in latest'


# ---------------------------------------------------------------------------
# Pure helpers (no AWS calls). Unit tested in cid/test/python/test_data_collection.py
# ---------------------------------------------------------------------------

class _CfnLoader(yaml.SafeLoader):  # pylint: disable=too-many-ancestors
    """ SafeLoader that turns CFN short-form tags (!Ref, !If, ...) into {'Tag': value} """


def _cfn_tag(loader, tag_suffix, node):
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        value = loader.construct_mapping(node, deep=True)
    return {tag_suffix: value}


_CfnLoader.add_multi_constructor('!', _cfn_tag)


def load_template(body) -> dict:
    """ Parse a CFN template body (YAML/JSON string, or an already-parsed dict) """
    if isinstance(body, dict):
        return body
    template = yaml.load(body, Loader=_CfnLoader)  # nosec B506
    if not isinstance(template, dict):
        raise CidCritical('Data collection template could not be parsed')
    return template


def parse_version(text: str):
    """ 'CID Data Collection Stack v3.14.12 - AWS Solution SO9011' -> 'v3.14.12' (None if absent) """
    match = VERSION_RE.search(text or '')
    return f'v{match.group(1)}.{match.group(2)}.{match.group(3)}' if match else None


def version_key(version: str) -> tuple:
    """ 'v3.14.12' -> (3, 14, 12); unknown versions sort first """
    match = VERSION_RE.search(version or '')
    return tuple(int(part) for part in match.groups()) if match else (0, 0, 0)


def module_id_from_include(param_name: str) -> str:
    """ Fallback module id: 'IncludeHealthEventsModule' -> 'health-events', 'IncludeTAModule' -> 'ta' """
    core = re.sub(r'^Include|Module$', '', param_name)
    core = re.sub(r'(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])', '-', core)
    return core.lower()


def _include_of_condition(condition):
    """ Include param for a condition like !Equals [!Ref IncludeXModule, 'yes'], else None """
    equals = condition.get('Equals') if isinstance(condition, dict) else None
    if isinstance(equals, list) and len(equals) == 2 and isinstance(equals[0], dict):
        ref = equals[0].get('Ref')
        if isinstance(ref, str) and ref.startswith('Include') and equals[1] == 'yes':
            return ref
    return None


def _template_file(template_url) -> str:
    """ Extract 'module-x.yaml' from a TemplateURL value (string or {'Sub': ...}) """
    match = re.search(r'([A-Za-z0-9_-]+\.ya?ml)', str(template_url))
    return match.group(1) if match else None


def _module_stacks(template: dict) -> dict:
    """ {Include param: (nested stack logical id, module template file)} via the stacks' Deploy<X> conditions """
    include_of_condition = {name: _include_of_condition(cond) for name, cond in template.get('Conditions', {}).items()}
    stacks = {}
    for logical_id, res in template.get('Resources', {}).items():
        if res.get('Type') == 'AWS::CloudFormation::Stack':
            include = include_of_condition.get(res.get('Condition'))
            if include and include not in stacks:
                stacks[include] = (logical_id, _template_file(res.get('Properties', {}).get('TemplateURL')))
    return stacks


def build_catalog(template: dict) -> dict:
    """ Module catalog {module_id: info} from a parsed deploy-data-collection.yaml.

    info keys: include, label, description, default, requires, companions,
    support_plan, stack (nested stack logical id), template (module template file).
    """
    params = template.get('Parameters', {})
    labels = template.get('Metadata', {}).get('AWS::CloudFormation::Interface', {}).get('ParameterLabels', {})
    declared = template.get('Metadata', {}).get('CidModules') or {}

    entries = {}
    for module_id, entry in declared.items():
        if isinstance(entry, dict) and entry.get('include') in params:
            entries[entry['include']] = (module_id, entry)
    for name in params:  # fallback for templates without (or with incomplete) CidModules
        if name.startswith('Include') and name.endswith('Module') and name not in entries:
            entries[name] = (module_id_from_include(name), {'include': name})

    stacks = _module_stacks(template)

    catalog = {}
    for include, (module_id, entry) in entries.items():
        param = params[include]
        stack, template_file = stacks.get(include, (None, None))
        catalog[module_id] = {
            'include': include,
            'label': display_label(labels.get(include, {}).get('default'), param.get('Description', '')) or module_id,
            'description': param.get('Description', ''),
            'default': param.get('Default'),
            'requires': list(entry.get('requires', [])),
            'companions': list(entry.get('companions', [])),
            'support_plan': entry.get('support-plan'),
            'stack': stack,
            'template': template_file,
        }
    return dict(sorted(catalog.items()))


def module_rows(latest: dict, deployed: dict, stack_params: dict, nested_status: dict) -> list:
    """ One row per module known to the latest and/or deployed template.

    Modules are matched on their Include<X>Module parameter, not on the module id: a
    deployed template released before Metadata.CidModules has fallback ids ('ta') that
    differ from the catalog ids in newer releases ('trusted-advisor').

    latest/deployed: catalogs from build_catalog (deployed may be {} when there is no stack)
    stack_params: {ParameterKey: ParameterValue} of the deployed stack
    nested_status: {nested stack logical id: ResourceStatus}
    """
    latest_by_include = {info['include']: (module_id, info) for module_id, info in latest.items()}
    deployed_by_include = {info['include']: (module_id, info) for module_id, info in deployed.items()}
    rows = []
    for include in set(latest_by_include) | set(deployed_by_include):
        module_id, info = latest_by_include.get(include) or deployed_by_include[include]
        deployed_info = deployed_by_include.get(include, (None, None))[1]
        if deployed_info is None:
            state = NEW_IN_LATEST if deployed else NOT_DEPLOYED
        elif stack_params.get(include) == 'yes':
            state = DEPLOYED
        else:
            state = NOT_DEPLOYED
        rows.append({
            'id': module_id,
            'label': info['label'],
            'state': state,
            'stack_status': nested_status.get(deployed_info['stack']) if state == DEPLOYED else None,
            'in_latest': include in latest_by_include,
            'info': info,
        })
    return sorted(rows, key=lambda row: row['id'])


def display_label(label: str, description: str = '') -> str:
    """ 'Include AWS Backup Collection Module' -> 'AWS Backup Collection' """
    text = re.sub(r'^Include\s+|\s+Module$', '', label or '').strip()
    return text or (description or '').split('. ')[0]


def format_banner(stack_name, deployed_version, latest_version) -> str:
    """ Version banner shown first by every dc-* command """
    if not stack_name:
        return f'Data Collection: <YELLOW>not deployed<END> in this account/region. Latest <BOLD>{latest_version or "unknown"}<END>'
    head = f'Data Collection stack <BOLD>{stack_name}<END>  deployed <BOLD>{deployed_version or "unknown"}<END>  latest <BOLD>{latest_version or "unknown"}<END>'
    if deployed_version and latest_version and version_key(latest_version) > version_key(deployed_version):
        return head + '  <YELLOW>(update available)<END>'
    if deployed_version and latest_version:
        return head + '  <GREEN>(up to date)<END>'
    return head


# ---------------------------------------------------------------------------
# Commands, mixed into Cid
# ---------------------------------------------------------------------------

class DataCollectionCommands():  # pylint: disable=no-member  # base/cfn are provided by Cid
    """ Data collection (dc-*) commands, mixed into Cid """

    @command(resources=False)
    def dc_status(self, **kwargs):  # pylint: disable=unused-argument
        """ Show the deployed Data Collection stack: version, modules and their nested stack status """
        state = self._dc_inventory()
        cid_print(format_banner(state['stack_name'], state['deployed_version'], state['latest_version']))
        if not state['stack_name']:
            cid_print('Run <BLUE><BOLD>cid-cmd dc-deploy<END> to deploy it (coming in a later phase).')
            return state
        cid_print(f'Status: {state["stack"]["StackStatus"]}   Region: {self.base.session.region_name}')
        deployed = [row for row in state['rows'] if row['state'] == DEPLOYED]
        cid_print(f'\n<BOLD>Deployed modules ({len(deployed)}):<END>')
        for row in deployed:
            status = row['stack_status'] or 'nested stack not found'
            color = 'GREEN' if status.endswith('_COMPLETE') and 'ROLLBACK' not in status else 'RED'
            cid_print(f'  {row["id"]:<22} <{color}>{status}<END>   {row["label"]}')
        new = [row['id'] for row in state['rows'] if row['state'] == NEW_IN_LATEST]
        if new:
            cid_print(f'\n<YELLOW>New modules in {state["latest_version"]}:<END> {", ".join(new)}  (see cid-cmd dc-list)')
        return state

    @command(resources=False)
    def dc_list(self, **kwargs):  # pylint: disable=unused-argument
        """ List the modules available in the latest Data Collection release and their state here """
        state = self._dc_inventory()
        cid_print(format_banner(state['stack_name'], state['deployed_version'], state['latest_version']))
        cid_print(f'\n<BOLD>{"MODULE":<22} {"STATE":<14} NOTES<END>')
        for row in state['rows']:
            info = row['info']
            notes = []
            if info.get('requires'):
                notes.append('requires ' + ', '.join(info['requires']))
            if info.get('support_plan'):
                notes.append(f'needs {info["support_plan"].title()} Support or higher')
            if not row['in_latest']:
                notes.append('not in latest release')
            color = {DEPLOYED: 'GREEN', NEW_IN_LATEST: 'YELLOW'}.get(row['state'], 'GREY')
            cid_print(f'  {row["id"]:<20} <{color}>{row["state"]:<14}<END> {row["label"]}' + (f'  <GREY>[{"; ".join(notes)}]<END>' if notes else ''))
        return state

    # --- internals ---------------------------------------------------------

    def _dc_inventory(self) -> dict:
        """ Discover the stack and combine it with the latest published template """
        latest_template = self._dc_latest_template()
        latest_catalog = build_catalog(latest_template)
        latest_version = parse_version(latest_template.get('Description'))

        stack = self._dc_find_stack()
        result = {
            'stack_name': None, 'stack': {},
            'deployed_version': None, 'latest_version': latest_version,
            'rows': module_rows(latest_catalog, {}, {}, {}),
        }
        if not stack:
            return result
        client = self.cfn.client
        body = client.get_template(StackName=stack['StackId'], TemplateStage='Original')['TemplateBody']
        deployed_catalog = build_catalog(load_template(body))
        params = {p['ParameterKey']: p.get('ParameterValue') for p in stack.get('Parameters', [])}
        nested = {}
        for page in client.get_paginator('list_stack_resources').paginate(StackName=stack['StackId']):
            for res in page['StackResourceSummaries']:
                if res['ResourceType'] == 'AWS::CloudFormation::Stack':
                    nested[res['LogicalResourceId']] = res['ResourceStatus']
        result.update({
            'stack_name': stack['StackName'],
            'stack': stack,
            'deployed_version': parse_version(stack.get('Description')),
            'parameters': params,
            'rows': module_rows(latest_catalog, deployed_catalog, params, nested),
        })
        return result

    def _dc_find_stack(self):
        """ --stack-name, then CID-DC, then root stacks whose Description starts with the DC prefix """
        client = self.cfn.client
        explicit = get_parameters().get('stack-name')
        for name in ([explicit] if explicit else [DEFAULT_STACK_NAME]):
            try:
                return client.describe_stacks(StackName=name)['Stacks'][0]
            except client.exceptions.ClientError as exc:
                if 'does not exist' not in str(exc):
                    raise
                if explicit:
                    raise CidCritical(f'Stack {explicit} not found in {self.base.session.region_name}') from exc
        candidates = [
            stack
            for page in client.get_paginator('describe_stacks').paginate()
            for stack in page['Stacks']
            if not stack.get('ParentId') and str(stack.get('Description', '')).startswith(STACK_DESCRIPTION_PREFIX)
        ]
        if not candidates:
            return None
        if len(candidates) == 1:
            return candidates[0]
        by_name = {stack['StackName']: stack for stack in candidates}
        choice = get_parameter('stack-name', message='Several Data Collection stacks found. Select one', choices=sorted(by_name))
        return by_name[choice]

    def _dc_latest_template(self) -> dict:
        """ Latest published parent template (version parsed from its Description).

        --dc-template (local path or URL) overrides it, for testing unreleased templates.
        """
        override = get_parameters().get('dc-template')
        if override and not re.match(r'^https?://', override):
            try:
                with open(override, encoding='utf-8') as file:
                    return load_template(file.read())
            except OSError as exc:
                raise CidCritical(f'Cannot read --dc-template {override}: {exc}') from exc
        bucket = get_parameters().get('cfn-source-bucket') or DEFAULT_CFN_SOURCE_BUCKET
        url = override or f'https://{bucket}.s3.amazonaws.com/{LATEST_TEMPLATE_KEY}'
        logger.debug(f'Fetching latest data collection template {url}')
        try:
            resp = requests.get(url, timeout=20, headers={'User-Agent': 'cid'})
            resp.raise_for_status()
        except requests.RequestException as exc:
            raise CidCritical(f'Cannot fetch the latest data collection template {url}: {exc}') from exc
        return load_template(resp.text)
