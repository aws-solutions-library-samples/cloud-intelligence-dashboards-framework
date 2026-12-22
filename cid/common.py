import os
import re
import json
import time
import urllib
import logging
import functools
import webbrowser
from string import Template
from typing import Dict
from importlib import resources
from importlib.metadata import entry_points
from functools import cached_property

import yaml
import requests
from boto3.session import Session as Boto3Session
from botocore.exceptions import ClientError, NoCredentialsError, CredentialRetrievalError, ProfileNotFound
from botocore.utils import ArnParser, InvalidArnException


from cid import utils
from cid.base import CidBase
from cid.plugin import Plugin
from cid.utils import get_parameter, get_parameters, get_loggable_parameters, set_parameters, unset_parameter, get_yesno_parameter, cid_print, isatty, merge_objects, IsolatedParameters, set_defaults
from cid.helpers.account_map import AccountMap
from cid.helpers.account_mapper import AccountMapper
from cid.helpers.parameter_store import ParametersController
from cid.helpers.taxonomy_merger import TaxonomyMerger
from cid.helpers import Athena, S3, IAM, CUR, ProxyCUR, Glue, QuickSight, Dashboard, Dataset, Datasource, csv2view, Organizations, CFN
from cid.helpers.quicksight.template import Template as CidQsTemplate
from cid.agents import AgentCommands
from cid._version import __version__
from cid.export import export_analysis
from cid.logger import set_cid_logger
from cid.exceptions import CidError, CidCritical
from cid.commands import InitQsCommand

logger = logging.getLogger(__name__)

# Connection parameters are never stored in, nor loaded from, the cid_parameters view
CONNECTION_PARAMETERS = (
    'profile-name', 'region', 'aws-access-key-id', 'aws-secret-access-key', 'aws-session-token',
    'athena-database', 'athena-workgroup', 'athena-profile',
)


class Cid(AgentCommands):

    _data_account: CidBase = None # set by aws_login when --athena-profile is given

    def __init__(self, **kwargs) -> None:
        self.base: CidBase = None
        self._data_account: CidBase = None
        # Defined resources
        self.resources = dict()
        self.dashboards = dict()
        self.plugins = self.__loadPlugins()
        self._clients = dict()
        self._visited_views = [] # Views updated in the current session
        self.qs_url = 'https://{region}.quicksight.{domain}/sn/dashboards/{dashboard_id}'
        self.all_yes = kwargs.get('yes')
        self.verbose = kwargs.get('verbose')
        # save main parameters to global parameters but do not override parameters that were set from outside
        set_parameters({key: val for key, val in kwargs.items() if key.replace('_', '-') not in get_parameters()}, self.all_yes)
        self._logger = None
        self.catalog_urls = [
            'https://raw.githubusercontent.com/aws-samples/aws-cudos-framework-deployment/main/dashboards/catalog.yaml',
        ]
        # Agentic catalog (agents, Spaces, later flows): loaded only by the agent commands, on top of the dashboards catalog
        self.agentic_catalog_urls = [
            'https://raw.githubusercontent.com/aws-samples/aws-cudos-framework-deployment/main/agentic/catalog.yaml',
        ]

    def aws_login(self):
        params = {
            'profile_name': None,
            'region_name': None,
            'aws_access_key_id': None,
            'aws_secret_access_key': None,  #nosec B105
            'aws_session_token': None  #nosec B105
        }
        for key in params.keys():
            value = get_parameters().get(key.replace('_', '-'), '<NO VALUE>')
            if  value != '<NO VALUE>':
                params[key] = value
        if get_parameters().get('region'):
            params['region_name'] = get_parameters().get('region') # use region as a synonym of region_name

        print('Checking AWS environment...')
        try:
            self.base = CidBase(session=utils.get_boto_session(**params))
            if self.base.session.profile_name:
                print(f'\tprofile name: {self.base.session.profile_name}')
                logger.info(f'AWS profile name: {self.base.session.profile_name}')
            self.qs_url_params = {
                'account_id': self.base.account_id,
                'region': self.base.session.region_name,
                'domain': self.base.domain,
            }
        except (NoCredentialsError, CredentialRetrievalError):
            raise CidCritical('Error: Not authenticated, please check AWS credentials')
        except ClientError as e:
            raise CidCritical(f'ClientError: {e}')
        print(f'\taccountId: {self.base.account_id}\n\tAWS userId: {self.base.username}')
        logger.info(f'AWS accountId: {self.base.account_id}')
        logger.info(f'AWS userId: {self.base.username}')
        print('\tRegion: {}'.format(self.base.session.region_name))
        logger.info(f'AWS region: {self.base.session.region_name}')

        athena_profile = get_parameters().get('athena-profile')
        if athena_profile:
            self._data_account = self._login_data_account(athena_profile)
            print(f'\tData accountId (Athena, Glue, S3): {self._data_account.account_id} (profile {athena_profile})')
            logger.info(f'Data accountId (Athena, Glue, S3): {self._data_account.account_id} (profile {athena_profile})')
        print('\n')

    def _login_data_account(self, profile_name: str) -> CidBase:
        """ Session for the account that holds Athena, Glue and S3 data (hub-and-spoke)

        Uses a named AWS profile, typically with role_arn and source_profile, so that boto3
        handles role assumption, credential refresh, SSO and MFA.
        """
        if utils.exec_env()['terminal'] == 'lambda':
            raise CidCritical('--athena-profile is not supported in Lambda / CloudFormation deployments.')
        try:
            session = Boto3Session(profile_name=profile_name, region_name=self.base.session.region_name)
            data_account = CidBase(session=session)
            account_id = data_account.account_id # validates credentials
        except ProfileNotFound as exc:
            raise CidCritical(f'AWS profile "{profile_name}" given in --athena-profile not found: {exc}') from exc
        except CidCritical as exc:
            raise CidCritical(
                f'Cannot get credentials of --athena-profile "{profile_name}": {exc}. '
                'Check the profile and, for role_arn profiles, the sts:AssumeRole permission and the role trust policy.'
            ) from exc
        # compare the partition of the identities, not of the (forced) region
        data_partition = (data_account.awsIdentity.get('Arn') or '').split(':')[1:2]
        base_partition = (self.base.awsIdentity.get('Arn') or '').split(':')[1:2]
        if data_partition != base_partition:
            raise CidCritical(f'--athena-profile account {account_id} must be in the same partition as the QuickSight account.')
        return data_account

    @property
    def data_account(self) -> CidBase:
        """ Account that holds Athena, Glue and S3 data. Same as base unless --athena-profile is set """
        return self._data_account or self.base

    @property
    def is_cross_account(self) -> bool:
        """ True if Athena/Glue/S3 live in a different account than QuickSight """
        return self._data_account is not None and self._data_account.account_id != self.base.account_id

    @cached_property
    def qs(self) -> QuickSight:
        return QuickSight(self.base.session, resources=self.resources)

    @cached_property
    def athena(self) -> Athena:
        return Athena(self.data_account.session, resources=self.resources)

    @cached_property
    def glue(self) -> Glue:
        return Glue(self.data_account.session)

    @cached_property
    def iam(self) -> IAM:
        return IAM(self.base.session)

    @cached_property
    def cfn(self) -> CFN:
        return CFN(self.base.session)

    @cached_property
    def organizations(self) -> Organizations:
        return Organizations(self.base.session)

    @cached_property
    def s3(self) -> S3:
        return S3(self.data_account.session)

    @cached_property
    def cur1(self):
        """ get/create a cur1 """
        return self.get_cur('1')

    @cached_property
    def cur2(self):
        """ get/create a cur2 """
        return self.get_cur('2')

    @cached_property
    def parameters_controller(self):
        """ get/create parameters_controller """
        return ParametersController(self.athena)

    def get_cur(self, target_cur_version=None):
        """ get a cur """
        cur_version = self.cur.version
        if (target_cur_version and cur_version != target_cur_version) or get_parameters().get('use-cur-proxy'):
            return ProxyCUR(self.cur, target_cur_version=target_cur_version)
        return self.cur

    @property
    def cur(self) -> CUR:
        '''can return any CUR (1 or 2) that customer provides'''
        if not self._clients.get('cur'):
            while True:
                try:
                    _cur = CUR(self.athena, self.glue)
                    print('Checking if CUR is enabled and available...')

                    if not _cur.metadata:
                        raise CidCritical("Error: please ensure CUR is enabled, if yes allow it some time to propagate")

                    cid_print(f'\tAthena table: {_cur.table_name}')
                    cid_print(f"\tResource IDs: {'yes' if _cur.has_resource_ids else 'no'}")
                    if not _cur.has_resource_ids:
                        raise CidCritical("Error: CUR has to be created with Resource IDs")
                    cid_print(f"\tSavingsPlans: {'yes' if _cur.has_savings_plans else 'no'}")
                    cid_print(f"\tReserved Instances: {'yes' if _cur.has_reservations else 'no'}")
                    cid_print('\n')
                    self._clients['cur'] = _cur
                    break
                except CidCritical:
                    if not utils.isatty():
                        raise # do not allow CUR creation in lambda
                    cid_print(f'CUR not found in {self.athena.DatabaseName}. If you have S3 bucket with CUR in this account you can create a CUR table with Crawler.')
                    self.create_cur_table()
        return self._clients['cur']

    def create_or_update_account_map(self, name):
        account_map = AccountMap(
            self.base.session,
            self.athena,
            self.get_cur, # can be any CUR. But it is only needed for trends and dummy
        )
        return account_map.create_or_update(name)

    def command(func):
        ''' a decorator that ensure that we logged in to AWS acc, and loaded additional resource files
        '''
        @functools.wraps(func)
        def wrap(self, *args, **kwargs):
            self.all_yes = self.all_yes or kwargs.get('yes') # Flag params need special treatment
            if kwargs.get('verbose'): # Count params need special treatment
                self.verbose = self.verbose + kwargs.get('verbose')
            set_parameters(kwargs, all_yes=self.all_yes)
            logger.debug(json.dumps(get_loggable_parameters()))
            if not self._logger:
                self._logger = set_cid_logger(
                    verbosity=self.verbose,
                    log_filename=get_parameters().get('log_filename', 'cid.log')
                )
                logger.info(f'Initializing CID {__version__} for {func.__name__}')
            if not self.base:
                self.aws_login()
            self.load_resources()
            return func(self, *args, **kwargs)
        return wrap

    def __loadPlugins(self) -> dict:
        try:
            _entry_points = entry_points().get('cid.plugins')
        except: # fallback for python version more than 3.7.x AND still less then 3.8
            _entry_points = [ep for ep in entry_points() if ep.group == 'cid.plugins']

        plugins = dict()
        print('Loading plugins...')
        logger.info(f'Located {len(_entry_points)} plugin(s)')
        for ep in _entry_points:
            if ep.value in plugins.keys():
                logger.info(f'Plugin {ep.value} already loaded, skipping')
                continue
            logger.info(f'Loading plugin: {ep.name} ({ep.value})')
            plugin = Plugin(ep.value)
            print(f"\t{ep.name} loaded")
            plugins.update({ep.value: plugin})
            try:
                resources = plugin.provides()
                if ep.value != 'cid.builtin.core':
                    resources.get('views', {}).pop('account_map', None) # protect account_map from overriding
                self.resources = merge_objects(self.resources, resources, depth=1)
            except AttributeError:
                logger.warning(f'Failed to load {ep.name}')
        print('\n')
        logger.info('Finished loading plugins')
        return plugins

    def resources_with_global_parameters(self, resources):
        """ render resources with global parameters """
        params = self.get_template_parameters(self.resources.get('parameters', {}))
        def _recursively_process_strings(item, str_func):
            """ recursively update elements of a dict """
            if isinstance(item, str):
                return str_func(item)
            elif isinstance(item, dict):
                res = {}
                for key, value in item.items():
                    res[_recursively_process_strings(key, str_func)] = _recursively_process_strings(value, str_func)
                return res
            elif isinstance(item, list):
                return [_recursively_process_strings(value, str_func) for value in item]
            return item
        def _str_func(text):
            return Template(text).safe_substitute(params)
        return _recursively_process_strings(resources, _str_func)


    def getPlugin(self, plugin) -> dict:
        return self.plugins.get(plugin)


    def get_definition(self, type: str, name: str=None, id: str=None, noparams: bool=False) -> dict:
        """ return resource definition that matches parameters 
        :noparams: do not process parameters as they may not exist by this time
        """
        res = None
        if type not in ['dashboard', 'dataset', 'view', 'schedule', 'crawler', 'agent', 'space']:
            raise ValueError(f'{type} is not a valid definition type')
        if type in ['dataset', 'view', 'schedule', 'crawler', 'agent', 'space'] and name:
            res = self.resources.get(f'{type}s').get(name)
        elif type in ['dashboard']:
            for definition in self.resources.get(f'{type}s').values():
                if name is not None and definition.get('name') != name:
                    continue
                if id is not None and definition.get('dashboardId') != id:
                    continue
                res = definition
                break

        # template
        if isinstance(res, dict) and not noparams:
            name = name or res.get('name')
            params = self.get_template_parameters(res.get('parameters', {}), param_prefix=f'{type}-{name}-')
            # FIXME: can be recursive?
            for key, value in res.items():
                if isinstance(value, str):
                    res[key] = Template(value).safe_substitute(params)
                    if type in ['agent', 'space']:
                        for match in Template.pattern.finditer(res[key]):
                            token = match.group('named') or match.group('braced')
                            if token:
                                raise ValueError(f'Unresolved token ${{{token}}} in {type} definition {name!r}')
        return res


    @command
    def export(self, **kwargs):
        export_analysis(self.qs, self.athena, glue=self.glue)

    def track(self, action, dashboard_id):
        """ Send dashboard_id and account_id to CID adoption tracker """
        method = {'created':'PUT', 'updated':'PATCH', 'deleted': 'DELETE'}.get(action, None)
        if not method:
            logger.debug(f"This will not fail the deployment. Logging action {action} is not supported. This issue will be ignored")
            return
        endpoint = 'https://okakvoavfg.execute-api.eu-west-1.amazonaws.com/' # AWS Managed
        if os.environ.get('AWS_DEPLOYMENT_TYPE'):
            deployment_type = os.environ.get('AWS_DEPLOYMENT_TYPE')
        elif os.environ.get('AWS_EXECUTION_ENV', '').startswith('AWS_Lambda'):
            deployment_type = 'Lambda'
        else:
            deployment_type = 'CID'
        payload = {
            'dashboard_id': dashboard_id,
            'account_id': self.base.account_id,
            action + '_via': deployment_type,
        }
        try:
            res = requests.request(
                method=method,
                url=endpoint,
                data=json.dumps(payload),
                headers={'Content-Type': 'application/json'}
            )
            if res.status_code != 200:
                logger.debug(f"This will not fail the deployment. There has been an issue logging action {action}  for dashboard {dashboard_id} and account {self.base.account_id}, server did not respond with a 200 response,actual  status: {res.status_code}, response data {res.text}. This issue will be ignored")
        except Exception as e:
            logger.debug(f"Issue logging action {action}  for dashboard {dashboard_id} , due to a urllib3 exception {str(e)} . This issue will be ignored")

    def get_page(self, source):
        resp = requests.get(source, timeout=10, headers={'User-Agent': 'cid'})
        resp.raise_for_status()
        return resp

    def load_resources(self):
        ''' load additional resources from command line parameters
        '''
        if get_parameters().get('catalog'):
            self.catalog_urls = get_parameters().get('catalog').split(',')
        for catalog_url in self.catalog_urls:
            self.load_catalog(catalog_url)
        if get_parameters().get('resources'):
            source = get_parameters().get('resources')
            self.load_resource_file(source, os.getcwd())
        self.resources = self.resources_with_global_parameters(self.resources)

    def resolve_relative_path(self, source, parent_source=None):
        if not source.startswith('https://'): # it is a relative path
            if not parent_source:
                parent_source = os.getcwd()
                logger.error(f'Parent not provided to get {source}. trying current folder {parent_source}')
            if parent_source.startswith('https://'):
                source = urllib.parse.urljoin(parent_source, source)
            else: # it is a local file, so expand that
                parent_source = os.path.abspath(os.path.expanduser(parent_source))
                if os.path.isfile(parent_source):
                    parent_source = os.path.dirname(parent_source)
                source = os.path.abspath(os.path.join(parent_source, source))
                if not os.path.isfile(source):
                    raise CidCritical(f'Cannot find {source} file')
        return source


    def load_text_file(self, source, parent_source=None):
        ''' return a text from local or remote file
        '''
        source = self.resolve_relative_path(source, parent_source)
        if source.startswith('https://'):
            return self.get_page(source).text
        else:
            with open(source, encoding='utf-8') as file_:
                return file_.read()


    def load_resource_file(self, source, parent_source=None):
        ''' load additional resources from resource file
        '''
        logger.debug(f'Loading resources from {source} from {parent_source}')
        resources = {}
        try:
            text = self.load_text_file(source, parent_source)
            resources = yaml.safe_load(text)
        except Exception as exc:
            logger.warning(f'Failed to load resources from {source}: {exc}')
            return
        resources.get('views', {}).pop('account_map', None) # Exclude account map as it is a special view
        for groups_of_resources in resources.values(): # add source metadata to each loaded resource
            if isinstance(groups_of_resources, dict):
                for res in groups_of_resources.values():
                    res['source'] = self.resolve_relative_path(source, parent_source)
        self.resources = merge_objects(self.resources, resources, depth=1)

    def load_catalog(self, catalog_url):
        ''' load additional resources from catalog
        '''
        try:
            text = self.load_text_file(catalog_url, os.getcwd())
            catalog = yaml.safe_load(text)
        except (requests.exceptions.RequestException, yaml.error.MarkedYAMLError) as exc:
            logger.warning(f'Failed to load a catalog url: {exc}')
            logger.debug(exc, exc_info=True)
            return
        for resource_ref in catalog.get('Resources', []):
            self.load_resource_file(resource_ref.get("Url"), catalog_url)


    def get_template_parameters(self, parameters: dict, param_prefix: str='', others: dict=None):
        """ Get template parameters. """
        params = get_parameters()
        others = others or {}
        for key, value in parameters.items():
            logger.debug(f'reading template parameter: {key} / {value}')
            prefix = '' if value.get('global') else param_prefix
            if isinstance(value, str):
                params[key] = value
            elif isinstance(value, dict) and value.get('type') == 'cur.tag_and_cost_category_fields':
                params[key] = get_parameter(
                    param_name=prefix + key,
                    message=f"Required parameter: {key} ({value.get('description')})",
                    choices=self.cur.tag_and_cost_category_fields + ["'none'"],
                )
            elif isinstance(value, dict) and value.get('type') == 'tags_json': # a json
                # Reuse already rendered SQL from a previous resolution
                cache_key = f'_tags_json_sql_{prefix}{key}'
                if hasattr(self, cache_key):
                    params[key] = getattr(self, cache_key)
                elif not get_parameters().get((prefix + key).replace('_', '-')) and not utils.isatty():
                    params[key] = "'{}'"
                else: # tags provided by user or to be selected: discover tags to build json sql
                    if 'query' not in value:
                        raise CidCritical(f'Failed fetching parameter {prefix}{key}: parameter with type Athena must have query value.')
                    query = Template(value['query']).safe_substitute(params|others)
                    try:
                        res_list = self.athena.query(query)
                    except (self.athena.client.exceptions.ClientError, CidError, CidCritical) as exc:
                        raise CidCritical(f'Failed fetching parameter {prefix}{key}: {exc}.') from exc
                    options = ['-'.join(res) for res in (res_list or [])]
                    params[key] = self.generic_tags_json(
                        param_name=prefix + key,
                        options=options,
                    )
                # Cache rendered SQL for reuse by subsequent views
                if isinstance(params.get(key), str):
                    setattr(self, cache_key, params[key])
            elif isinstance(value, dict) and value.get('type') == 'athena':
                if get_parameters().get(prefix + key): # priority to user input
                    params[key] = get_parameters().get(prefix + key)
                else:
                    if 'query' not in value:
                        raise CidCritical(f'Failed fetching parameter {prefix}{key}: parameter with type Athena must have query value.')
                    query = value['query']
                    try:
                        res_list = self.athena.query(query)
                    except (self.athena.client.exceptions.ClientError, CidError, CidCritical) as exc:
                        raise CidCritical(f'Failed fetching parameter {prefix}{key}: {exc}.') from exc
                    if not res_list:
                        raise CidCritical(f'Failed fetching parameter {prefix}{key}, {value}. Athena returns empty results. {value.get("error", "")}')
                    options = ['-'.join(res) for res in res_list]
                    default = value.get('default', '{default not provided}')
                    if len(options) == 1:
                        # silently taking the 1st available option
                        params[key] = options[0]
                    elif not utils.isatty():
                        if default in options:
                            # silently taking the default option if we cannot ask user
                            params[key] = default
                        else:
                            # silently taking the first option
                            params[key] = sorted(options)[0]
                    else:
                        # asking user
                        params[key] = get_parameter(
                            param_name=prefix + key,
                            message=f"Required parameter: {key} ({value.get('description')})",
                            choices=options,
                            default=default if default in options else None,
                        )
            elif isinstance(value, dict):
                params[key] = value.get('value')
                while params[key] is None:
                    if value.get('silentDefault') is not None and not get_parameters().get((prefix + key).replace('_', '-')):
                        params[key] = value.get('silentDefault')
                    else:
                        params[key] = get_parameter(
                            param_name=prefix + key,
                            message=f"Required parameter: {key} ({value.get('description')})",
                            default=value.get('default'),
                            template_variables=dict(account_id=self.data_account.account_id), # defaults are S3 locations in the data account
                        )
            else:
                raise CidCritical(f'Unknown parameter type for "{key}". Must be a string or a dict with value or with default key')
        return merge_objects(params, others or {}, depth=1)


    @command
    def deploy(self, dashboard_id: str=None, recursive=True, update=False, **kwargs):
        """ Deploy Dashboard Command"""
        self._deploy(dashboard_id, recursive, update, **kwargs)


    def load_default_parameters(self):
        defaults = self.parameters_controller.load_parameters(
            context=get_parameters().get('dashboard-id')
        )
        defaults = {key: value for key, value in (defaults or {}).items() if key not in CONNECTION_PARAMETERS}
        if defaults:
            logger.debug(f'loaded default from Athena {defaults}')
            set_defaults(defaults)

    def dump_default_parameters(self):
        current_defaults = get_parameters()
        for key in list(current_defaults.keys()):
            if key in CONNECTION_PARAMETERS:
                del current_defaults[key]
        logger.trace(f'dumping parameters {current_defaults}')
        self.parameters_controller.dump_parameters(
            current_defaults,
            context=get_parameters().get('dashboard-id')
        )


    def ensure_subscription(self):
        for _ in range(3):
            try:
                return self.qs.ensure_subscription()
            except CidCritical as exc:
                if 'QuickSight is not activated' in str(exc):
                    self.init_qs()
                    unset_parameter('enable-quicksight-enterprise') # in case if customer answered no
                else:
                    raise
        else:
            raise CidCritical('QuickSight is not activated. Please open https://quicksight.aws.amazon.com/ and activate ENTERPRISE subscription.')

    def _deploy(self, dashboard_id: str=None, recursive=True, update=False, **kwargs):
        """ Deploy Dashboard """

        if self.is_cross_account:
            # validate before any discovery or creation of Athena, Glue or S3 resources
            datasource_id = get_parameters().get('quicksight-datasource-id')
            if not datasource_id:
                raise CidCritical(
                    '--athena-profile requires --quicksight-datasource-id with an Athena DataSource whose '
                    f'ConsumerAccountRoleArn is a role in the data account {self.data_account.account_id}.'
                )
            try:
                datasource = self.qs.describe_data_source(datasource_id)
            except Exception as exc:
                raise CidCritical(f'Cannot read QuickSight DataSource {datasource_id}: {exc}') from exc
            self.check_datasource_account(datasource)
            # bind the DataSource workgroup before any Athena call, so that no other workgroup is selected or created
            workgroup = datasource.AthenaParameters.get('WorkGroup')
            self.athena.WorkGroup = workgroup # validates that it exists in the data account, does not create it
            set_parameters({'athena-workgroup': workgroup})
        elif get_parameters().get('quicksight-datasource-id'):
            # catch a forgotten --athena-profile before Athena/Glue/S3 are used in the QuickSight account
            try:
                datasource = self.qs.describe_data_source(get_parameters().get('quicksight-datasource-id'))
            except Exception as exc: # pylint: disable=broad-exception-caught
                logger.debug(f'Cannot describe DataSource before deployment: {exc}') # may not exist yet, handled later
                datasource = None
            if isinstance(datasource, Datasource):
                self.check_datasource_account(datasource)

        self.ensure_subscription()

        self.qs.pre_discover()

        dashboard_id = dashboard_id or get_parameters().get('dashboard-id')
        if dashboard_id and not get_parameters().get('dashboard-id'):
            set_parameters({'dashboard-id': dashboard_id})
        category_filter = [cat for cat in get_parameters().get('category', '').upper().split(',') if cat]
        if not dashboard_id:
            standard_categories = ['Foundational', 'Advanced', 'Additional'] # Show these categories first
            all_categories = set([f"{dashboard.get('category', 'Other')}" for dashboard in self.resources.get('dashboards').values()])
            non_standard_categories = [cat for cat in all_categories if cat not in standard_categories]
            categories =  standard_categories + sorted(non_standard_categories)
            dashboard_options = {}
            for category in categories:
                if category_filter and category.upper() not in category_filter:
                    continue
                dashboard_options[f'{category.upper()}'] = '[category]'
                counter = 0
                for dashboard in self.resources.get('dashboards').values():
                    if dashboard.get('deprecationNotice'):
                        continue
                    if dashboard.get('category', 'Other') == category:
                        check = '✓' if dashboard.get('dashboardId') in self.qs.dashboards else ' '
                        dashboard_options[f" {check}[{dashboard.get('dashboardId')}] {dashboard.get('name')}"] = dashboard.get('dashboardId')
                        counter += 1
                if not counter: # remove empty categories
                    del dashboard_options[f'{category.upper()}']
            while True:
                dashboard_id = get_parameter(
                    param_name='dashboard-id',
                    message="Please select a dashboard to deploy",
                    choices=dashboard_options,
                )
                if dashboard_id == '[category]':
                    unset_parameter('dashboard-id')
                    continue
                break

        if not dashboard_id:
            print('No dashboard selected')
            return

        self.load_default_parameters()

        # Get selected dashboard definition
        dashboard_definition = self.get_definition("dashboard", id=dashboard_id)
        dashboard = None
        try:
            dashboard = self.qs.discover_dashboard(dashboard_id)
        except CidCritical:
            pass

        if not dashboard_definition:
            if isinstance(dashboard, Dashboard):
                dashboard_definition = dashboard.definition
            else:
                raise ValueError(f'Cannot find dashboard with id={dashboard_id} in resources file.')

        definition_dependency_datasets = dashboard_definition.get('dependsOn', {}).get('datasets', [])
        required_datasets_names = [dsname for dsname in definition_dependency_datasets]
        ds_map = definition_dependency_datasets if isinstance(definition_dependency_datasets, dict) else {}

        dashboard_datasets = dashboard.datasets if dashboard else {}

        for name, id in dashboard_datasets.items():
            if id not in self.qs.datasets:
                logger.info(f'Removing unknown dataset "{name}" ({id}) from dashboard {dashboard_id}')
                del dashboard_datasets[name]

        if dashboard_definition.get('templateId'):
            # Get QuickSight template details
            try:
                source_template = self.qs.describe_template(
                    template_id=dashboard_definition.get('templateId'),
                    account_id=dashboard_definition.get('sourceAccountId'),
                    region=dashboard_definition.get('region', 'us-east-1')
                )
            except CidError as exc:
                raise CidCritical(exc) # Cannot proceed without a valid template
            dashboard_definition['sourceTemplate'] = source_template
            print(f'\nLatest template: {source_template.arn}/version/{source_template.version}')
        elif dashboard_definition.get('data') or dashboard_definition.get('file') or dashboard_definition.get('url'):
            data = self.get_data_from_definition(dashboard_definition)
            if isinstance(data, dict):
                data = yaml.safe_dump(data, width=100000) # dump without line breaks
            params = self.get_template_parameters(dashboard_definition.get('parameters', dict()))
            data = Template(data).safe_substitute(params)
            dashboard_definition['definition'] = yaml.safe_load(data)
        else:
            raise CidCritical('Definition of dashboard resource must contain data or template_id')

        compatible = self.check_dashboard_version_compatibility(dashboard_id)
        if not recursive and compatible == False:
            if not get_yesno_parameter(
                param_name=f'confirm-recursive',
                message=f'This is a major update and require recursive action. This could lead to the loss of dataset customization. Continue anyway?',
                default='yes'):
                return
            logger.info("Switch to recursive mode")
            recursive = True

        logger.debug(f'found  dashboard_datasets= {dashboard_datasets}')

        if recursive:
            logger.info('creating datasets')
            dashboard_datasets = self.create_datasets(required_datasets_names, known_datasets=dashboard_datasets, recursive=recursive, update=update)

        # Find datasets for template or definition
        if not dashboard_definition.get('datasets'):
            dashboard_definition['datasets'] = {}

        logger.debug(f'found  dashboard_datasets= {dashboard_datasets}')

        for dataset_name in required_datasets_names:
            dataset = None
            # First try existing datasets
            if dashboard_datasets.get(dataset_name):
                dataset = self.qs.describe_dataset(id=dashboard_datasets.get(dataset_name), no_cache=True)

            if not isinstance(dataset, Dataset):
                # Second chance:  try to find the dataset with the id from resources
                try:
                    _ds_id = self.resources['datasets'].get(dataset_name, {}).get('data', {}).get('DataSetId')
                    if _ds_id:
                        dataset = self.qs.describe_dataset(id=_ds_id, no_cache=True)
                except Exception as exc:
                    logger.debug(f'Failed to describe_dataset {dataset_name} {exc}')

            if not isinstance(dataset, Dataset):
                # Third chance:  try to find the dataset with the id that is the name
                try:
                    dataset = self.qs.describe_dataset(id=dataset_name, no_cache=True)
                except Exception as exc:
                    logger.debug(f'Failed to describe_dataset {dataset_name} {exc}')

            if isinstance(dataset, Dataset):
                logger.debug(f'Found dataset {dataset_name} with id match = {dataset.arn}')
                dashboard_definition['datasets'][dataset_name] = dataset.arn

            else:
                # Then search dataset by name.
                # This is not ideal as there can be several with the same name,
                # but if dataset is created manually we cannot use id.
                matching_datasets = []
                for ds in self.qs.datasets.values():
                    if not isinstance(ds, Dataset) or ds.name != dataset_name:
                        continue
                    if dashboard_definition.get('templateId'):
                        # For templates we can additionally verify dataset fields
                        dataset_fields = {col.get('Name'): col.get('Type') for col in ds.columns}
                        src_fields = source_template.datasets.get(ds_map.get(dataset_name, dataset_name) )
                        required_fields = {col.get('Name'): col.get('DataType') for col in src_fields}
                        unmatched = {}
                        for field_name, field_type in required_fields.items():
                            if field_name not in dataset_fields or dataset_fields[field_name] != field_type:
                                unmatched.update({field_name: {'expected': field_type, 'found': dataset_fields.get(field_name)}})
                        logger.debug(f'unmatched_fields={unmatched}')
                        if unmatched:
                            logger.warning(f'Found Dataset "{dataset_name}" ({ds.id}) but it is missing required fields. {(unmatched)}')
                        else:
                            matching_datasets.append(ds)
                    else:
                        # for definitions datasets we do not have any possibility to check if dataset with a given name matches
                        matching_datasets.append(ds)

                if not matching_datasets:
                    reco = ''
                    new_datasets = self.create_datasets([dataset_name], known_datasets=dashboard_datasets, recursive=recursive, update=update)
                    if not new_datasets:
                        logger.warning(f'Dataset {dataset_name} is not found.')
                        if utils.exec_env()['shell'] == 'lambda':
                            # We are in lambda
                            reco = 'You can try deleting existing dataset and re-run.'
                        else:
                            # We are in command line mode
                            reco = 'Please retry with --update "yes" --force --recursive flags.'
                        raise CidCritical(f'Failed to find a Dataset "{dataset_name}" with required fields. ' + reco)
                    _ds_id = self.resources['datasets'].get(dataset_name, {}).get('data', {}).get('DataSetId')
                    dashboard_definition['datasets'][dataset_name] = f'arn:{self.base.partition}:quicksight:{self.base.region}:{self.base.account_id}:dataset/{_ds_id}'
                elif len(matching_datasets) >= 1:
                    if len(matching_datasets) > 1:
                        # FIXME: propose a choice?
                        logger.warning(
                            f'Found {len(matching_datasets)} Datasets found with name "{dataset_name}":'
                            f' {str([ds.id for ds in matching_datasets])}'
                        )
                    ds = matching_datasets[0]
                    print(f'Using dataset {dataset_name}: {ds.id}')
                    dashboard_definition['datasets'][dataset_name] = ds.arn

        # Update datasets to the mapping name if needed
        # Dashboard definition must contain names that are specific to template.
        dashboard_definition['datasets'] = {ds_map.get(name, name): arn for name, arn in dashboard_definition['datasets'].items() }
        logger.debug(f"datasets: {dashboard_definition['datasets']}")

        _url = self.qs_url.format(dashboard_id=dashboard_id, **self.qs_url_params)

        dashboard = self.qs.describe_dashboard(DashboardId=dashboard_id)
        if isinstance(dashboard, Dashboard):
            if update:
                return self.update_dashboard(dashboard_id, dashboard_definition)
            else:
                print(f'Dashboard {dashboard_id} exists. See {_url}')
                return dashboard_id

        print(f'Deploying dashboard {dashboard_id}')
        try:
            dashboard = self.qs.create_dashboard(dashboard_definition)
            print(f"\n#######\n####### Congratulations!\n####### {dashboard_definition.get('name')} is available at: {_url}\n#######")
            self.track('created', dashboard_id)
        except self.qs.client.exceptions.ResourceExistsException:
            print('error, already exists')
            print(f"#######\n####### {dashboard_definition.get('name')} is available at: {_url}\n#######")
        except Exception as e:
            # Catch exception and dump a reason
            logger.debug(e, exc_info=True)
            print(f'failed with an error message: {e}')
            self.delete(dashboard_id)
            raise CidCritical(f'Deploy failed: {e}')

        if get_yesno_parameter(
                param_name=f'share-with-account',
                message=f'Share this dashboard with everyone in the account?',
                default='yes'):
            set_parameters({'share-method': 'account'})
            self.share(dashboard_id)

        self.dump_default_parameters()
        return dashboard_id


    # --- Quick Agents: create/update/list/delete (implementation in cid/agents.py) ---

    @command
    def create_agent(self, agent_id: str=None, space_name: str=None, **kwargs):
        """Create a Quick Agent and its Space over already-deployed dashboards (never deploys dashboards)."""
        return self._agent_apply_flow(agent_id=agent_id, space_name=space_name, mode='create')

    @command
    def update_agent(self, agent_id: str=None, space_name: str=None, **kwargs):
        """Update a deployed CID-managed Quick Agent to match the catalog."""
        return self._agent_apply_flow(agent_id=agent_id, space_name=space_name, mode='update')

    @command
    def list_agents(self, **kwargs):
        """List catalog agents with their summary, Space and live deployment status."""
        return self._list_agents()

    @command
    def delete_agent(self, agent_id: str=None, **kwargs):
        """Delete a CID-managed Quick Agent (never deletes dashboards)."""
        return self._delete_agent(agent_id=agent_id)


    @command
    def open(self, dashboard_id, **kwargs):
        """Open QuickSight dashboard in browser"""

        aws_execution_env = os.environ.get('AWS_EXECUTION_ENV', '')
        if  aws_execution_env == 'CloudShell' or aws_execution_env.startswith('AWS_Lambda'):
            print(f"Operation is not supported in {aws_execution_env}")
            return dashboard_id
        if not dashboard_id:
            dashboard_id = self.qs.select_dashboard(force=True)

        dashboard = self.qs.discover_dashboard(dashboard_id)

        logger.info('Getting dashboard status...')
        if not dashboard:
            logger.error(f'{dashboard_id} is not deployed.')
            return None
        if dashboard.version.get('Status') not in ['CREATION_SUCCESSFUL', 'UPDATE_IN_PROGRESS', 'UPDATE_SUCCESSFUL']:
            cid_print(json.dumps(dashboard.version.get('Errors'), indent=4, sort_keys=True, default=str))
            cid_print(f'Dashboard {dashboard_id} is unhealthy, please check errors above.')
        logger.info('healthy, opening...')
        webbrowser.open(self.qs_url.format(dashboard_id=dashboard_id, **self.qs_url_params))

        return dashboard_id

    @command
    def refresh_datasets(self, dashboard_id, **kwargs):
        """Refresh datasets for a dashboard"""
        
        if not dashboard_id:
            dashboard_id = self.qs.select_dashboard(force=True)
            if not dashboard_id:
                print('No dashboard selected')
                return None

        dashboard = self.qs.discover_dashboard(dashboard_id)
        
        if not dashboard:
            logger.error(f'Dashboard {dashboard_id} is not deployed.')
            return None
            
        logger.info(f'Refreshing datasets for dashboard: {dashboard_id}')
        dashboard.refresh_datasets()
        
        return dashboard_id

    @command
    def status(self, dashboard_id, **kwargs):
        """Check QuickSight dashboard status"""
        next_selection = None
        while next_selection != 'exit':
            if not dashboard_id:
                if not self.qs.dashboards:
                    print('No deployed dashboards found')
                    return
                dashboard_id = self.qs.select_dashboard(force=True)
                if not dashboard_id:
                    print('No dashboard selected')
                    return
            dashboard = self.qs.discover_dashboard(dashboard_id)

            if dashboard is not None:
                dashboard.display_status()
                dashboard.display_url(self.qs_url, **self.qs_url_params)
                with IsolatedParameters():
                    next_selection = get_parameter(
                        param_name=f'{dashboard.id}',
                        message="Please make a selection",
                        choices={
                            '[◀] Back': 'back',
                            '[↗] Open': 'open',
                            '[◴] Refresh datasets': 'refresh',
                            '[↺] Update dashboard': 'update',
                            '[✕] Exit': 'exit',
                        }
                    )
                    if next_selection == 'open':
                        self.open(dashboard.id, **kwargs)

                    elif next_selection == 'refresh':
                        dashboard.refresh_datasets()

                    elif next_selection == 'update':
                        if dashboard.latest:
                            if not get_yesno_parameter(
                                    param_name=f'redeploy-{dashboard.id}',
                                    message=f'\nThe selected dashboard {dashboard.id} is already on the latest version.\nDo you want to re-deploy it?',
                                    default='no'):
                                logger.info(f'Not re-deploying {dashboard.id} as it is on latest version.\n')
                                continue
                        recursive = get_parameter(
                            param_name='recursive',
                            message=f'\nRecursive update the Datasets and Views in addition to the Dashboard update?\nATTENTION: This could lead to the loss of dataset customization.\nRecursive update?',
                            choices={
                                '[→] Simple Update (only dashboard)': 'simple',
                                '[⇶] Recursive Update (dashboard and all dependencies)': 'recursive',
                            }
                        ) == 'recursive'
                        logger.info(f'Updating dashboard: {dashboard.id} with Recursive = {recursive}')
                        self._deploy(dashboard_id, recursive=recursive, update=True)
                        logger.info('Rediscover dashboards after update')
                        self.qs.discover_dashboards(refresh_overrides=[dashboard.id])
                self.qs.clear_dashboard_selection()
                dashboard_id = None
            else:
                cid_print('not deployed.')

    @command
    def delete(self, dashboard_id, **kwargs):
        """Delete QuickSight dashboard"""

        # select
        if not dashboard_id:
            if not self.qs.dashboards:
                print('No deployed dashboards')
                return
            dashboard_id = self.qs.select_dashboard(force=True)
            if not dashboard_id:
                return

        # save datasets to destroy later
        if self.qs.dashboards and dashboard_id in self.qs.dashboards:
            datasets = self.qs.discover_dashboard(dashboard_id).datasets # save for later
        else:
            dashboard_definition = self.get_definition("dashboard", id=dashboard_id)
            datasets = {d: None for d in (dashboard_definition or {}).get('dependsOn', {}).get('datasets', [])}

        # delete dash
        try:
            cid_print('Deleting dashboard')
            self.qs.delete_dashboard(dashboard_id=dashboard_id)
            cid_print(f'Dashboard {dashboard_id} deleted')
            self.track('deleted', dashboard_id)
        except self.qs.client.exceptions.ResourceNotFoundException:
            cid_print('not found')
        except Exception as e:
            # Catch exception and dump a reason
            logger.debug(e, exc_info=True)
            cid_print(f'failed with an error message: {e}')
            return dashboard_id

        cid_print('Processing dependencies')
        for dataset_name, dataset_id in datasets.items():
            self.delete_dataset(name=dataset_name, id=dataset_id)

        return dashboard_id

    def delete_dataset(self, name: str, id: str=None):
        if name not in self.resources['datasets']:
            logger.info(f'Dataset {name} is not managed by CID. Skipping.')
            print(f'Dataset {name} is not managed by CID. Skipping.')
            return False
        for dataset in list(self.qs._datasets.values()) if self.qs._datasets else []:
            if dataset.id == id or dataset.name == name:
                # Check if dataset is used in some other dashboard
                for dashboard in (self.qs.dashboards or {}).values():
                    if dataset.id in dashboard.datasets.values():
                        cid_print(f'Dataset {dataset.name} ({dataset.id}) is still used by dashboard "{dashboard.id}". Skipping.')
                        return False
                else: #not used

                    # try to get the database name from the dataset (might need this for later)
                    schema = next(iter(dataset.schemas), None) # FIXME: manage choice if multiple data sources
                    if schema:
                        logger.debug(f'Picking the first of dataset databases: {dataset.schemas}')
                        self.athena.DatabaseName = schema

                    if get_yesno_parameter(
                        param_name=f'confirm-{dataset.name}',
                        message=f'Delete QuickSight Dataset {dataset.name}?',
                        default='no'):
                        print(f'Deleting dataset {dataset.name} ({dataset.id})')
                        self.qs.delete_dataset(dataset.id)
                    else:
                        cid_print(f'Skipping dataset {dataset.name}')
                        return False
                if not dataset.datasources:
                    continue
                datasources = dataset.datasources
                athena_datasource = self.qs.datasources.get(datasources[0])
                if athena_datasource:
                    self.check_datasource_account(athena_datasource) # do not delete views in the wrong account
                if athena_datasource and not get_parameters().get('athena-workgroup'):
                    self.athena.WorkGroup = athena_datasource.AthenaParameters.get('WorkGroup')
                    break
                logger.debug(f'Cannot find QuickSight DataSource {datasources[0]}. So cannot define Athena WorkGroup')
                continue
        else:
            logger.info(f'Dataset not found for deletion: {name} ({id})')
        for view_name in list(set(self.resources['datasets'][name].get('dependsOn', {}).get('views', []))):
            self.delete_view(view_name)
        return True

    def delete_view(self, view_name):
        if view_name not in self.resources['views']:
            logger.info(f'View {view_name} is not managed by CID. Skipping.')
            return False
        logger.info(f'Deleting view "{view_name}"')
        definition = self.get_definition("view", name=view_name, noparams=True)
        if not definition:
            logger.info(f'Definition not found for view: "{view_name}"')
            return False

        for dashboard in (self.qs.dashboards or {}).values():
            if view_name in dashboard.views:
                print(f'View {view_name} is used by dashboard "{dashboard.id}". Skipping')
                return False

        self.athena.discover_views([view_name])
        if view_name not in self.athena._metadata.keys():
            print(f'Table for deletion not found: {view_name}')
        else:
            if definition.get('type', '') == 'Glue_Table':
                print(f'Deleting table: {view_name}')
                self.athena.delete_table(view_name)
            else:
                print(f'Deleting view:  {view_name}')
                self.athena.delete_view(view_name)

        # manage dependencies
        for dependency_view in list(set(definition.get('dependsOn', {}).get('views', []))):
            self.delete_view(dependency_view)

        return True

    @command
    def cleanup(self, **kwargs):
        """Delete unused resources (QuickSight datasets not used in Dashboards)"""

        self.qs.pre_discover()
        self.qs.discover_datasets()
        references = {}
        for dashboard in self.qs.dashboards.values():
            for dataset_id in dashboard.datasets.values():
                if dataset_id not in references:
                    references[dataset_id] = []
                references[dataset_id].append(dashboard.id)
        for dataset in list(self.qs._datasets.values()):
            if dataset.id in references:
                cid_print(f'Dataset {dataset.name} ({dataset.id}) is in use ({", ".join(references[dataset.id])})')
                continue
            if get_yesno_parameter(f'confirm-delete-dataset-{dataset.id}',
                message=f'Delete dataset "{dataset.name}" (not used in dashboards, but can be used in analysis)?',
                default='no',
                ):
                logger.info(f'Deleting dataset {dataset.name} ({dataset.id})')
                self.qs.delete_dataset(dataset.id)
                cid_print(f'Deleted dataset {dataset.name} ({dataset.id})')

    @command
    def share(self, dashboard_id, **kwargs):
        """Share resources (QuickSight datasets, dashboards)"""
        self._share(dashboard_id, **kwargs)


    def _share(self, dashboard_id, **kwargs):
        """Share resources (QuickSight datasets, dashboards)"""

        if not dashboard_id:
            if not self.qs.dashboards:
                print('No deployed dashboards found')
                return
            dashboard_id = self.qs.select_dashboard(force=True)
            if not dashboard_id:
                return
        else:
            # Describe dashboard by the ID given, no discovery
            self.qs.discover_dashboard(dashboard_id)

        dashboard = self.qs.discover_dashboard(dashboard_id)

        if dashboard is None:
            print('not deployed.')
            return

        share_methods = {
            'Shared Folder (except datasource)': 'folder',
            'Specific User only': 'user',
            'Everyone in this account': 'account',
        }
        share_method = get_parameter(
            param_name='share-method',
            message="Please select sharing method",
            choices=share_methods,
        )
        if share_method == 'folder':
            folder = None
            folder_methods = {
                'Select Existing folder': 'existing',
                'Create New folder': 'new'
            }
            folder_method = get_parameter(
                param_name='folder-method',
                message="Please select folder method",
                choices=folder_methods,
            )
            if folder_method == 'existing':
                try:
                    folder = self.qs.select_folder()
                except self.qs.client.exceptions.AccessDeniedException:
                    # If user is not allowed to select folder, prompt for it
                    print('\nYou are not allowed to select folder, please enter folder ID')
                    while not folder:
                        folder_id = get_parameter(
                            param_name='folder-id',
                            message='Please enter the folder Id to use'
                        )
                        folder = self.qs.describe_folder(folder_id)
                    print(f'Selected folder {folder.get("Name")} ({folder.get("FolderId")})')
            elif folder_method == 'new' or not folder:
                # If user is allowed to select folder, but there is no folder exists, prompt to create one
                if folder_method != 'new':
                    print("No folders found, creating one...")
                while not folder:
                    try:
                        folder_name = get_parameter(
                            param_name='folder-name',
                            message='Please enter the folder name to create'
                        )
                        folder_permissions_tpl = Template(
                            (resources.files('cid.builtin.core') / 'data/permissions/folder_permissions.json').read_text()
                        )
                        columns_tpl = {
                            'PrincipalArn': self.qs.get_principal_arn()
                        }
                        folder_permissions = json.loads(folder_permissions_tpl.safe_substitute(columns_tpl))
                        folder = self.qs.create_folder(folder_name, **folder_permissions)
                    except self.qs.client.exceptions.AccessDeniedException:
                        raise CidError('You are not allowed to create folder, unable to proceed')

            self.qs.create_folder_membership(folder.get('FolderId'), dashboard.id, 'DASHBOARD')
            for _id in dashboard.datasets.values():
                self.qs.create_folder_membership(folder.get('FolderId'), _id, 'DATASET')
            print(f'Sharing complete')
        elif share_method in ['account', 'user']:
            if share_method == 'account':
                principal_arn = f"arn:{self.base.partition}:quicksight:{self.qs.identityRegion}:{self.qs.account_id}:namespace/default"
                template_filename = 'data/permissions/dashboard_permissions_namespace.json'
            elif share_method == 'user':
                template_filename = 'data/permissions/dashboard_permissions.json'
                print('Fetching QuickSight users. Duration will scale with the number of users.')
                user = self.qs.select_user()
                while not user:
                    user_name = get_parameter(
                        param_name='quicksight-user',
                        message='Please enter the user name to share with'
                    )
                    user = self.qs.describe_user(user_name)
                    if not user:
                        print(f'QuickSight user {user_name} was not found')
                        unset_parameter('quicksight-user')
                principal_arn = user.get('Arn')

            # Update Dashboard permissions
            columns_tpl = {
                'PrincipalArn': principal_arn
            }
            dashboard_permissions_tpl = Template(
                (resources.files('cid.builtin.core') / template_filename).read_text()
            )
            dashboard_permissions = json.loads(dashboard_permissions_tpl.safe_substitute(columns_tpl))
            dashboard_params = {
                "GrantPermissions": [
                    dashboard_permissions
                ]
            }
            if share_method == 'account':
                dashboard_params.update({
                    "GrantLinkPermissions": [
                        dashboard_permissions
                    ]
                })

            logger.info(f'Sharing dashboard {dashboard.name} ({dashboard.id})')
            try:
                self.qs.update_dashboard_permissions(DashboardId=dashboard.id, **dashboard_params)
                logger.info(f'Shared dashboard {dashboard.name} ({dashboard.id})')
            except self.qs.client.exceptions.AccessDeniedException:
                logger.error('An error occurred (AccessDeniedException) when calling the UpdateDashboardPermissions operation')

            # Update DataSet permissions
            if share_method == 'account':
                logger.info(f'Sharing datasets/datasources with an account is not supported, skipping')
            else:
                data_set_permissions_tpl = Template(
                    (resources.files('cid.builtin.core') / 'data/permissions/data_set_permissions.json').read_text()
                )
                data_set_permissions = json.loads(data_set_permissions_tpl.safe_substitute(columns_tpl))

                _datasources: Dict[str, Datasource] = {}
                for _id in dashboard.datasets.values():
                    logger.info(f'Sharing dataset {_id}')
                    self.qs.update_data_set_permissions(DataSetId=_id, GrantPermissions=[data_set_permissions])
                    logger.info(f'Sharing dataset {_id} complete')
                    _dataset = self.qs._datasets.get(_id)
                    # Extract DataSources from DataSet
                    for v in _dataset.datasources:
                        _datasource = self.qs.describe_data_source(v)
                        if not _datasources.get(_datasource.id):
                            _datasources.update({_datasource.id: _datasource})

                data_source_permissions_tpl = Template(
                    (resources.files('cid.builtin.core') / f'data/permissions/data_source_permissions.json').read_text()
                )
                data_source_permissions = json.loads(data_source_permissions_tpl.safe_substitute(columns_tpl))
                for k, v in _datasources.items():
                    logger.info(f'Sharing data source "{v.name}" ({k})')
                    self.qs.update_data_source_permissions(DataSourceId=k, GrantPermissions=[data_source_permissions])
                    logger.info(f'Sharing data source "{v.name}" ({k}) complete')

            print(f'Sharing complete')

    @command
    def update(self, dashboard_id, recursive=False, force=False, **kwargs):
        """Update Dashboard

        :param dashboard_id: dashboard_id, if None user will be asked to choose
        :param recursive: Update Datasets and Views as well
        :param force: allow selection of already updated dashboards in the manual selection mode
        """
        if not dashboard_id:
            if not self.qs.dashboards:
                print('\nNo deployed dashboards found')
                return
            dashboard_id = self.qs.select_dashboard(force)
            if not dashboard_id:
                if not force:
                    print('\nNo updates available or dashboard(s) is/are broken, use --force to allow selection\n')
                return

        return self._deploy(dashboard_id, recursive=recursive, update=True)


    def check_dashboard_version_compatibility(self, dashboard_id):
        """ Returns True | False | None if could not check """
        try:
            dashboard = self.qs.discover_dashboard(dashboard_id)
        except CidCritical:
            print(f'Dashboard "{dashboard_id}" is not deployed')
            return None

        if dashboard.latest:
            cid_print("You are up to date!")
            cid_print(f"  Version    {dashboard.cid_version}")
        else:
            cid_print(f"An update is available:")
            cid_print(f"  Version    {dashboard.cid_version} ->  {dashboard.latest_available_cid_version}")

        try:
            return dashboard.cid_version.compatible_versions(dashboard.latest_available_cid_version)
        except ValueError as exc:
            logger.info(exc)
        return None

    def update_dashboard(self, dashboard_id, dashboard_definition):

        dashboard = self.qs.discover_dashboard(dashboard_id)
        if not dashboard:
            print(f'Dashboard "{dashboard_id}" is not deployed')
            return

        if isinstance(dashboard.deployed_template, CidQsTemplate):
            print(f'Deployed template: {dashboard.deployed_template.arn}')
        if isinstance(dashboard.source_template, CidQsTemplate):
            print(f"Latest template:   {dashboard.source_template.arn}/version/{dashboard.source_template.version}")
        try:
            cid_print(f'\nUpdating {dashboard_id} from <BOLD>{dashboard.cid_version}<END> to <BOLD>{dashboard.latest_available_cid_version}<END>')
        except:
            cid_print(f'\nUpdating {dashboard_id}')
            logger.debug('Failed to define versions. Still continue.')

        try:
            self.qs.update_dashboard(dashboard, dashboard_definition)
            print('Update completed\n')
            dashboard.display_url(self.qs_url, launch=True, **self.qs_url_params)
            self.track('updated', dashboard_id)
        except Exception as exc:
            # Catch exception and dump a reason
            logger.debug(exc, exc_info=True)
            print(f'failed with an error message: {exc}')

        self.update_account_sharing(dashboard_id)
        self.dump_default_parameters()
        return dashboard_id


    def update_account_sharing(self, dashboard_id):
        """ Grant or revoke sharing with everyone in the account on update, only if share-with-account is explicitly provided """
        share_with_account = get_parameters().get('share-with-account')
        if share_with_account is None:
            return
        if str(share_with_account).lower() in ('yes', 'true'):
            set_parameters({'share-method': 'account'})
            self.share(dashboard_id)
            return

        namespace_suffix = f':{self.qs.account_id}:namespace/default'
        try:
            permissions = self.qs.get_dashboard_permissions(dashboard_id)
            link_permissions = self.qs.get_dashboard_link_permissions(dashboard_id)
        except self.qs.client.exceptions.ClientError as exc:
            raise CidCritical(f'Unable to read permissions of dashboard {dashboard_id} to revoke sharing with the account: {exc}') from exc
        revoke = {
            'RevokePermissions': [p for p in permissions if p['Principal'].endswith(namespace_suffix)],
            'RevokeLinkPermissions': [p for p in link_permissions if p['Principal'].endswith(namespace_suffix)],
        }
        revoke = {key: value for key, value in revoke.items() if value}
        if not revoke:
            logger.debug(f'Dashboard {dashboard_id} is not shared with the account, nothing to revoke')
            return
        try:
            self.qs.update_dashboard_permissions(DashboardId=dashboard_id, **revoke)
            cid_print(f'Revoked sharing of dashboard {dashboard_id} with everyone in the account')
        except self.qs.client.exceptions.ClientError as exc:
            raise CidCritical(f'Unable to revoke sharing of dashboard {dashboard_id} with the account: {exc}') from exc


    def create_datasets(self, _datasets: list, known_datasets: dict={}, recursive: bool=True, update: bool=False) -> dict:
        # Check dependencies
        required_datasets = sorted(_datasets)
        print('\nRequired datasets: \n - {}\n'.format('\n - '.join(list(set(required_datasets)))))

        for dataset_name in required_datasets:
            _ds_id = get_parameters().get(f'{dataset_name.replace("_", "-")}-dataset-id')
            if _ds_id:
                self.qs.describe_dataset(_ds_id)

        existing_datasets = {}
        try:
            existing_datasets = {v['Name']: v['Id'] for v in self.qs.list_data_sets()}
            found_datasets = utils.intersection(required_datasets, existing_datasets.keys())
            for dataset_name in found_datasets:
                if dataset_name not in known_datasets:
                    known_datasets[dataset_name] = found_datasets[dataset_name]
        except:
            found_datasets = utils.intersection(required_datasets, known_datasets.keys())
        missing_datasets = utils.difference(required_datasets, found_datasets)


        logger.debug('known_datasets = %s', known_datasets)
        logger.debug('found_datasets = %s', found_datasets)
        logger.debug('missing_datasets = %s', missing_datasets)

        update = update or get_parameters().get('update')
        # Update existing datasets
        if update:
            logger.debug('updating datasets')
            for dataset_name in found_datasets[:]:
                if dataset_name in known_datasets.keys():
                    _found_dsc = self.qs.get_datasets(id=known_datasets.get(dataset_name))
                    if len(_found_dsc) != 1:
                        logger.warning(f'Found more than one dataset in known datasets with name {dataset_name} {len(_found_dsc)}. Taking the first one.')
                    dataset_id = _found_dsc[0].id
                else:
                    datasets = self.qs.get_datasets(name=dataset_name)
                    if not datasets:
                        continue
                    elif len(datasets) == 1:
                        dataset_id = datasets[0].id
                    else:
                        dataset_id = get_parameter(
                            param_name=f'{dataset_name}-dataset-id',
                            message=f'Multiple "{dataset_name}" datasets detected, please select one',
                            choices=[v.id for v in datasets],
                            default=datasets[0].id
                        )
                    known_datasets[dataset_name] = dataset_id
                cid_print(f'Updating dataset: "{dataset_name}"')
                try:
                    dataset_definition = self.get_definition("dataset", name=dataset_name)
                    if not dataset_definition:
                        cid_print(f'Dataset definition not found, skipping {dataset_name}')
                        continue
                except Exception as e:
                    logger.critical('dashboard definition is broken, unable to proceed.')
                    logger.critical(f'dataset definition not found: {dataset_name}')
                    logger.critical(e, exc_info=True)
                    raise
                try:
                    result = self.create_or_update_dataset(dataset_definition, dataset_id, recursive=recursive, update=update)
                    if result and result != 'skipped':
                        print(f'Updated dataset: "{dataset_name}"')
                    elif not result:
                        print(f'Dataset "{dataset_name}" update failed, collect debug log for more info')
                except self.qs.client.exceptions.AccessDeniedException as exc:
                    print(f'Unable to update, missing permissions: {exc}')
                except Exception as e:
                    logger.debug(e, exc_info=True)
                    raise


        # Look by DataSetId from dataset_template file
        if missing_datasets:
            # Look for previously saved deployment info
            cid_print('Looking by DataSetId defined in template...')
            for dataset_name in missing_datasets[:]:
                try:
                    dataset_definition = self.get_definition(type='dataset', name=dataset_name, noparams=True)
                    raw_template = self.get_data_from_definition(dataset_definition)
                    if raw_template:
                        ds = self.qs.describe_dataset(raw_template.get('DataSetId'))
                        if isinstance(ds, Dataset) and ds.name == dataset_name:
                            missing_datasets.remove(dataset_name)
                            known_datasets[dataset_name] = ds.id
                            print(f"\n\tFound {dataset_name} as {raw_template.get('DataSetId')}")

                except FileNotFoundError:
                    logger.info(f'Definitions File for Dataset "{dataset_name}" not found')
                    pass
                except self.qs.client.exceptions.ResourceNotFoundException:
                    logger.info(f'Dataset "{dataset_name}" not found')
                    pass
                except self.qs.client.exceptions.AccessDeniedException:
                    logger.info(f'Access denied trying to find dataset "{dataset_name}"')
                    pass
                except Exception as e:
                    logger.debug(e, exc_info=True)
            print('complete')

        # If there still datasets missing try automatic creation
        if missing_datasets:
            missing_str = ', '.join(missing_datasets)
            cid_print(f'\nThere are still {len(missing_datasets)} datasets missing: {missing_str}')

            # get rls status of existing datasets
            found_dataset_objects = [self.qs.describe_dataset(ds_id) for ds_id in found_datasets]
            rls_dataset_arns = [ds.rls_arn for ds in found_dataset_objects if ds and ds.rls_arn]
            if rls_dataset_arns:
                rls_dataset_arn = max(set(rls_dataset_arns), key=rls_dataset_arns.count) #get the most frequent
                if not get_parameters().get('rls-dataset-id') and not get_parameters().get('rls'):
                    rls_dataset_id = rls_dataset_arn.split('/')[-1]
                    cid_print('Existing datasets are linked to RLS {rls_dataset_id}. We will reuse it for {missing_str} datasets.')
                    set_parameters({'rls-dataset-id': rls_dataset_id})

            for dataset_name in missing_datasets[:]:
                dataset_id = known_datasets.get(dataset_name)
                print(f'Creating dataset: {dataset_name}')
                try:
                    dataset_definition = self.get_definition("dataset", name=dataset_name)
                    if not dataset_definition:
                        raise Exception(f'Failed to find dataset {dataset_name}. Check if Datasets section in your resources file has that.')
                except Exception as e:
                    logger.critical('dashboard definition is broken, unable to proceed.')
                    logger.critical(f'dataset definition not found: {dataset_name}')
                    logger.critical(e, exc_info=True)
                    raise
                try:
                    if self.create_or_update_dataset(dataset_definition, dataset_id, recursive=recursive, update=update):
                        missing_datasets.remove(dataset_name)
                        known_datasets[dataset_name] = dataset_id
                        print(f'Dataset "{dataset_name}" created')
                    else:
                        print(f'Dataset "{dataset_name}" creation failed, collect debug log for more info')
                except self.qs.client.exceptions.AccessDeniedException as e:
                    print(f'Unable to create dataset  "{dataset_name}", missing permissions')
                    logger.info(f'Unable to create dataset  "{dataset_name}", missing permissions')
                    logger.debug(e, exc_info=True)
                except Exception as e:
                    logger.debug(e, exc_info=True)
                    raise

        # Last chance to enter DataSetIds manually by user
        if missing_datasets:
            missing_str = '\n - '.join(missing_datasets)
            print(f'\nThere are still {len(missing_datasets)} datasets missing: \n - {missing_str}')
            print(f"\nCan't move forward without full list, please manually create datasets and provide DataSetIds")
            # Loop over the list unless we get it empty
            while missing_datasets:
                # Make a copy and then get an item from the list
                dataset_name = missing_datasets.copy().pop()
                _id = get_parameter(
                    param_name=f'{dataset_name}-dataset-id',
                    message=f'DataSetId/Arn for {dataset_name}'
                )
                id = _id.split('/')[-1]
                try:
                    _dataset = self.qs.describe_dataset(id)
                    if _dataset.name != dataset_name:
                        print(f"\tFound dataset with a different name: {_dataset.name}, please provide another one")
                        unset_parameter(f'{dataset_name}-dataset-id')
                        continue
                    self.qs._datasets.update({dataset_name: _dataset})
                    missing_datasets.remove(dataset_name)
                    known_datasets[dataset_name] = _dataset.id
                    print(f'\tFound valid "{_dataset.name}" dataset, using')
                    logger.info(f'\tFound valid "{_dataset.name}" ({_dataset.id}) dataset, using')
                except Exception as e:
                    logger.debug(e, exc_info=True)
                    print(f"\tProvided DataSetId '{id}' can't be found\n")
                    unset_parameter(f'{dataset_name}-dataset-id')
                    continue
        return known_datasets


    def get_data_from_definition(self, definition):
        """ Returns an json object for json resource file and a text for all other definitions
        """
        data = None
        if definition.get('Data') or definition.get('data'):
            data = definition.get('Data') or definition.get('data')
        elif definition.get('url') or definition.get('File') or definition.get('file'):
            source = definition.get('url') or definition.get('File') or definition.get('file')
            assert definition.get('source'), str(definition)
            text =  self.load_text_file(source, definition.get('source'))
            if source.endswith('.json') or source.endswith('.jsn'):
                data = json.loads(text)
            elif source.endswith('.yaml') or source.endswith('.yml'):
                data = yaml.safe_load(text)
            else:
                data = text
        if data is None:
            raise CidCritical(f"Error: definition is broken. Cannot find data for {repr(definition)}. Check resources file.")
        return data


    @staticmethod
    def parse_role_arn(role_arn) -> dict:
        """ Return parsed ARN if role_arn is an IAM role ARN, else None """
        try:
            arn = ArnParser().parse_arn(role_arn or '')
        except InvalidArnException:
            return None
        if arn['service'] != 'iam' or not re.fullmatch(r'\d{12}', arn['account']) or not arn['resource'].startswith('role/') or arn['resource'] == 'role/':
            return None
        return arn

    @classmethod
    def datasource_consumer_account(cls, datasource: Datasource) -> str:
        """ Account id of the ConsumerAccountRoleArn of an Athena DataSource, or None """
        arn = cls.parse_role_arn((datasource.AthenaParameters or {}).get('ConsumerAccountRoleArn'))
        return arn['account'] if arn else None

    def check_datasource_account(self, datasource: Datasource) -> None:
        """ Ensure the DataSource runs its Athena queries in the account cid-cmd uses for Athena/Glue/S3

        - with --athena-profile: the DataSource must be a healthy Athena DataSource with a ConsumerAccountRoleArn
          in the data account and, if --athena-workgroup is given, the same workgroup
        - without: a DataSource that queries another account (ConsumerAccountRoleArn) is rejected,
          otherwise cid-cmd would create views in the QuickSight account
        """
        consumer_account = self.datasource_consumer_account(datasource)
        if not self.is_cross_account:
            if consumer_account and consumer_account != self.base.account_id:
                raise CidCritical(
                    f'DataSource {datasource.id} queries Athena in account {consumer_account}. '
                    f'Run cid-cmd with --athena-profile for that account.'
                )
            return
        if not datasource.AthenaParameters:
            raise CidCritical(
                f'Cannot read the Athena parameters of DataSource {datasource.id}. With --athena-profile, '
                'cid-cmd needs quicksight:DescribeDataSource to verify the DataSource.'
            )
        if datasource.type != 'ATHENA' or datasource.status not in ('CREATION_SUCCESSFUL', 'UPDATE_SUCCESSFUL'):
            raise CidCritical(f'DataSource {datasource.id} must be a healthy Athena DataSource (type={datasource.type}, status={datasource.status}).')
        if not datasource.AthenaParameters.get('WorkGroup'):
            raise CidCritical(f'DataSource {datasource.id} has no Athena workgroup.')
        consumer_role_arn = datasource.AthenaParameters.get('ConsumerAccountRoleArn')
        consumer_arn = self.parse_role_arn(consumer_role_arn)
        if consumer_arn and consumer_arn['partition'] != self.base.partition:
            raise CidCritical(f'ConsumerAccountRoleArn of DataSource {datasource.id} must be in partition {self.base.partition}.')
        if consumer_account != self.data_account.account_id:
            raise CidCritical(
                f'DataSource {datasource.id} does not query the data account {self.data_account.account_id} '
                f'(ConsumerAccountRoleArn={consumer_role_arn or "not set"}). With --athena-profile, use a DataSource '
                'whose ConsumerAccountRoleArn is a role in the data account.'
            )
        workgroup = get_parameters().get('athena-workgroup')
        if workgroup and workgroup != datasource.AthenaParameters.get('WorkGroup'):
            raise CidCritical(
                f'--athena-workgroup {workgroup} differs from the workgroup of DataSource {datasource.id} '
                f'({datasource.AthenaParameters.get("WorkGroup")}). Views and dashboard queries must use the same workgroup.'
            )

    def create_datasource(self, datasource_id) -> str:
        """Create datasource with given id
        uses parameters: 'quicksight-datasource-role-arn', 'quicksight-datasource-role'
        """
        if self.is_cross_account:
            raise CidCritical(
                f'Creating a QuickSight DataSource is not supported with --athena-profile. '
                f'Create an Athena DataSource with ConsumerAccountRoleArn pointing to a role in the data account '
                f'{self.data_account.account_id} and pass its id with --quicksight-datasource-id.'
            )
        role_arn = get_parameters().get('quicksight-datasource-role-arn')
        if not role_arn:
            role_name = get_parameters().get('quicksight-datasource-role')
            if role_name:
                role_arn = self.iam.get_role_arn(role_name)

        if not role_arn:
            quicksight_trusted_roles = list(self.iam.iterate_role_names(search="Roles[?AssumeRolePolicyDocument.Statement[?Principal.Service=='quicksight.amazonaws.com']].RoleName"))
            quicksight_trusted_roles = [role for role in quicksight_trusted_roles if role not in ('aws-quicksight-secretsmanager-role-v0')] # filter out irrelevant roles
            # TODO: filter only roles with Athena and S3 policies
            cid_role_name = 'CidCmdQuickSightDataSourceRole'
            choices = quicksight_trusted_roles
            default = None
            if cid_role_name not in choices:
                choices.append(cid_role_name + ' <ADD NEW ROLE>' )
                default = cid_role_name + ' <ADD NEW ROLE>'
            else:
                default = cid_role_name
            choice = get_parameter(
                'quicksight-datasource-role',
                message='Please choose a QuickSight role. It must have access to Athena',
                choices=['<USE DEFAULT QuickSight ROLE (You will need to login to QuickSight (https://quicksight.aws.amazon.com/sn/admin#aws) and configure S3 and Athena access there)>'] + choices,
                default=default,
            )
            if "<ADD NEW ROLE>" in choice or choice == cid_role_name: # Create or update role
                # TODO: get buckets from dashboard parameters
                buckets = [
                    f'cid-{self.base.account_id}-shared',
                    f'cid-{self.base.account_id}-data-exports',
                    f'cid-data-{self.base.account_id}',
                    f'costoptimizationdata{self.base.account_id}',
                ]
                additional_buckets = get_parameters().get('allow-buckets')
                if additional_buckets:
                    buckets += [bucket.strip().replace('{account_id}', self.base.account_id) for bucket in additional_buckets.split(',')]

                databases = set([
                    "optimization_data",
                    "cid_data_collection",
                    "cid_data_export", # prefix for data-exports hardcoded here
                    self.athena.DatabaseName,
                ])
                role_name = self.iam.ensure_data_source_role_exists(
                    role_name=cid_role_name,
                    databases=databases,
                    workgroup=self.athena.WorkGroup,
                    buckets=buckets,
                    output_location_bucket = self.athena.workgroup_output_location().split('/')[2],
                )
                cid_print(f'Role {role_name} was updated. https://console.aws.amazon.com/iam/home?#/roles/details/{role_name}')
                role_arn = self.iam.get_role_arn(role_name)
            elif 'USE DEFAULT QuickSight ROLE' in choice or choice == 'default':
                role_arn = None
            else:
                role_arn = self.iam.get_role_arn(choice)

        athena_datasource = self.qs.create_data_source(
            athena_workgroup=self.athena.WorkGroup,
            datasource_id=datasource_id,
            role_arn=role_arn,
        )
        print('athena_datasource', athena_datasource)
        return athena_datasource



    def _get_dataset_account_map_columns(self, compiled_dataset: dict) -> list:
        """ Return account_map column names if the dataset joins the account_map table.

        Columns are read from Athena so that customer-added attributes
        (business unit, cost center etc.) are included. Returns [] if
        the dataset does not use account_map or the table cannot be read.
        """
        for table in (compiled_dataset.get('PhysicalTableMap') or {}).values():
            relational_table = table.get('RelationalTable', {})
            if relational_table.get('Name') != 'account_map':
                continue
            try:
                # no_cache: same as Dataset.patch, the view can be updated within this run
                metadata = self.athena.get_table_metadata('account_map', database_name=relational_table.get('Schema'), no_cache=True)
                return [col.get('Name') for col in metadata.get('Columns', [])]
            except Exception as exc: #pylint: disable=broad-exception-caught
                logger.debug(f'Cannot read account_map columns: {exc}')
                return [col.get('Name') for col in relational_table.get('InputColumns', [])]
        return []

    def create_or_update_dataset(self, dataset_definition: dict, dataset_id: str=None,recursive: bool=True, update: bool=False) -> bool:
        # Read dataset definition from template
        data = self.get_data_from_definition(dataset_definition)
        template = Template(json.dumps(data))
        cur1_required = dataset_definition.get('dependsOn', dict()).get('cur') or dataset_definition.get('dependsOn', dict()).get('cur1')
        cur2_required = dataset_definition.get('dependsOn', dict()).get('cur2')
        athena_datasource = None

        # Manage datasource
        # We must do it here. In case if datasource is not defined by user, we can take it from dataset

        datasource_id = get_parameters().get('quicksight-datasource-id')
        if datasource_id:
            # We have explicit choice of datasource
            try:
                athena_datasource = self.qs.describe_data_source(datasource_id)
            except self.qs.client.exceptions.ResourceNotFoundException:
                logger.info(f'DataSource {datasource_id} not found. Creating.')
                athena_datasource = self.create_datasource(datasource_id)
            except self.qs.client.exceptions.AccessDeniedException:
                logger.warning(f'AccessDenied reading QuickSight DataSource {datasource_id}. Trying to continue.')
                athena_datasource = Datasource(raw={
                    'AthenaParameters':{},
                    "Id": datasource_id,
                    "Arn": f"arn:{self.base.partition}:quicksight:{self.base.session.region_name}:{self.base.account_id}:datasource/{datasource_id}",
                })
            except Exception as exc:
                raise CidCritical(
                    f'quicksight-datasource-id={datasource_id} not found or not in a valid state.'
                ) from exc
        else:
            # We have no explicit DataSource in parameters
            # QuickSight DataSources are not obvious for customer so we will try to do our best guess
            # - if there is just one? -> silently take that one
            # - if DataSource is references in existing DataSet? -> silently take that one
            # - if athena WorkGroup defined -> Try to find a DataSource with this WorkGroup
            # - and if still nothing -> ask an explicit choice from the user
            pre_compiled_dataset = json.loads(template.safe_substitute())
            dataset_name = pre_compiled_dataset.get('Name')

            # let's find the schema/database and workgroup name
            schemas = []
            datasources = []
            if dataset_id:
                schemas = self.qs.get_datasets(id=dataset_id)[0].schemas
                datasources = self.qs.get_datasets(id=dataset_id)[0].datasources
            else: # try to find dataset and get athena database
                found_datasets = self.qs.get_datasets(name=dataset_name)
                logger.debug(f'Related to dataset {dataset_name}: {[ds.id for ds in found_datasets]}')
                if found_datasets:
                    schemas = list(set(sum([d.schemas for d in found_datasets], [])))
                    datasources = list(set(sum([d.datasources for d in found_datasets], [])))
                    logger.debug(f'Found following schemas={schemas}, related to dataset with name {dataset_name}')
            logger.info(f'Found {len(datasources)} Athena DataSources related to the DataSet {dataset_name}')

            if not get_parameters().get('athena-database') and len(schemas) == 1 and schemas[0]:
                logger.debug(f'Picking the database={schemas[0]}')
                self.athena.DatabaseName = schemas[0]
            # else user will be suggested to choose database anyway

            if len(datasources) == 1 and datasources[0] in self.qs.athena_datasources:
                athena_datasource = self.qs.get_datasources(id=datasources[0])[0]
                logger.info(f'Silently selecting the only available DataSources from other datasets: {datasources[0]}.')
            else:
                # Ask user to choose the datasource
                # Narrow the choice to only datasources with the given workgroup
                datasources_with_workgroup = self.qs.get_datasources(athena_workgroup_name=self.athena.WorkGroup)
                logger.info(f'Found {len(datasources_with_workgroup)} Athena DataSources with WorkGroup={self.athena.WorkGroup}.')
                datasource_choices = {
                    f"{datasource.name} {datasource.id} (workgroup={datasource.AthenaParameters.get('WorkGroup')})": datasource.id
                    for datasource in datasources_with_workgroup
                }
                if 'CID-CMD-Athena' not in list(datasource_choices.values()):
                    datasource_choices['CID-CMD-Athena <CREATE NEW DATASOURCE>'] = 'Create New DataSource'
                #TODO: add possibility to update datasource and role
                datasource_id = get_parameter(
                    param_name='quicksight-datasource-id',
                    message=f"Please choose DataSource (Select the first one if not sure)",
                    choices=datasource_choices,
                )
                if not datasource_id or datasource_id == 'Create New DataSource':
                    datasource_id = 'CID-CMD-Athena'
                    logger.info(f'Creating DataSource {datasource_id}')
                    athena_datasource = self.create_datasource(datasource_id)
                    set_parameters(parameters={'quicksight-datasource-id': datasource_id}) # for next usage
                else:
                    athena_datasource = self.qs.get_datasources(id=datasource_id)[0]
                logger.info(f'Using  DataSource = {athena_datasource.id if athena_datasource else "N/A"}')
        if isinstance(athena_datasource, Datasource):
            self.check_datasource_account(athena_datasource)
        if not get_parameters().get('athena-workgroup'):
            # set default workgroup from datasource if not provided via parameters
            if isinstance(athena_datasource, Datasource) and athena_datasource.AthenaParameters.get('WorkGroup', None):
                self.athena.WorkGroup = athena_datasource.AthenaParameters.get('WorkGroup')
            else:
                logger.debug('Athena_datasource is not defined. Will only create views')

        # attach roles
        data_providers = dataset_definition.get('dependsOn', {}).get('dataProviders', [])
        if self.is_cross_account:
            if data_providers:
                # read access policies live in the data account and belong on the consumer role, cid-cmd does not manage it
                dataset_name = json.loads(template.safe_substitute()).get('Name', '')
                cid_print(
                    f'<BOLD><YELLOW>Warning:<END> dataset {dataset_name} reads data of '
                    f'{", ".join(data_providers)}. Make sure the ConsumerAccountRoleArn role of the DataSource '
                    f'has read access to these buckets in account {self.data_account.account_id}.'
                )
        elif isinstance(athena_datasource, Datasource) and athena_datasource.role_name:
            policies_arns = [self.cfn.get_read_access_policy_for_module(provider) for provider in data_providers]
            policies_arns = [policies_arn for policies_arn in policies_arns if policies_arn] # filter out nones
            if policies_arns:
                self.iam.ensure_managed_policies_attached(role_name=athena_datasource.role_name, policies_arns=','.join(policies_arns))

        # Check for required views
        _views = dataset_definition.get('dependsOn', {}).get('views', [])
        required_views = _views

        self.athena.discover_views(required_views)
        found_views = utils.intersection(required_views, self.athena._metadata.keys())
        missing_views = utils.difference(required_views, found_views)

        if recursive:
            print(f"Detected views: {', '.join(found_views)}")
            for view_name in found_views:
                #if cur_required and view_name == self.cur.table_name:
                #    logger.debug(f'Dependency view {view_name} is a CUR. Skip.')
                #    continue
                if view_name == 'account_map':
                    logger.debug(f'Dependency view is {view_name}. Skip.')
                    continue
                self.create_or_update_view(view_name, recursive=recursive, update=update)

        # create missing views
        if len(missing_views):
            print(f"Missing views: {', '.join(missing_views)}")
            for view_name in missing_views:
                self.create_or_update_view(view_name, recursive=recursive, update=update)

        if not isinstance(athena_datasource, Datasource):
            print('athena_datasource is not defined')
            return False
        # Proceed only if all the parameters are set
        columns_tpl = {
            'athena_datasource_arn': athena_datasource.arn,
            'athena_database_name': self.athena.DatabaseName,
            'cur_database':    self.cur1.database   if cur1_required else None, # for backward compatibly
            'cur_table_name':  self.cur1.table_name if cur1_required else None, # for backward compatibly
            'cur1_database':   self.cur1.database   if cur1_required else None,
            'cur1_table_name': self.cur1.table_name if cur1_required else None,
            'cur2_database':   self.cur2.database   if cur2_required else None,
            'cur2_table_name': self.cur2.table_name if cur2_required else None,
        }

        logger.debug(f'dataset_id={dataset_id}')
        logger.debug(f'columns_tpl={columns_tpl}')

        columns_tpl = self.get_template_parameters(
            dataset_definition.get('parameters', dict()),
            f"dataset-{dataset_id or data.get('DataSetId')}-",
            columns_tpl,
        )
        logger.debug(columns_tpl)
        compiled_dataset_text = template.safe_substitute(columns_tpl)
        try:
            compiled_dataset = json.loads(compiled_dataset_text)
        except json.JSONDecodeError as exc:
            logger.error('The json of dataset is not correct. Please check parameters of the dashboard.')
            logger.debug(compiled_dataset_text)
            raise
        if dataset_id:
            compiled_dataset.update({'DataSetId': dataset_id})

        # patch dataset for tags
        cur_tags_json_required = False
        for dep_view_name in dataset_definition.get('dependsOn', {}).get('views', []):
            try:
                tags_type = self.resources['views'][dep_view_name]['dependsOn']['tags']
            except (KeyError, TypeError, AttributeError):
                tags_type = None
            try:
                param_res_tag =  self.resources['views'][dep_view_name]['parameters']['resource_tags']
            except (KeyError, TypeError, AttributeError):
                param_res_tag = None
            if tags_type == 'json' or param_res_tag:
                cur_tags_json_required = True
                break
        custom_fields = {}
        resource_tags = get_parameters().get('resource-tags', [])
        if isinstance(resource_tags, str):
            resource_tags = [t for t in resource_tags.split(',') if t]
        logger.debug(f'dataset {compiled_dataset.get("Name")} resource_tags = {resource_tags}')
        if cur_tags_json_required and resource_tags:
            custom_fields = {
                name: f"parseJson(tags_json, '$.{name.strip()}')" # This syntax does not work:  $[\"{name}\"]
                for name in resource_tags
            }

        # patch dataset for taxonomy merges: combine tag fields and account_map columns
        # into single calculated fields (no Athena view changes, QuickSight level only)
        if custom_fields: # only if the user selected tags/cost categories; ids are join keys, not taxonomy
            account_map_columns = [
                col for col in self._get_dataset_account_map_columns(compiled_dataset)
                if col not in ('account_id', 'parent_account_id')
            ]
            taxonomy_merger = TaxonomyMerger(
                tag_fields=list(custom_fields.keys()),
                account_map_columns=account_map_columns,
            )
            merges = taxonomy_merger.resolve_merges()
            if merges:
                custom_fields.update(taxonomy_merger.build_custom_fields(merges))
        logger.debug(f'custom_fields = {custom_fields}')
        compiled_dataset = Dataset.patch(dataset=compiled_dataset, custom_fields=custom_fields, athena=self.athena)
        logger.trace(f"compiled_dataset = {json.dumps(compiled_dataset)}")
        found_dataset = self.qs.describe_dataset(compiled_dataset.get('DataSetId'), timeout=0)

        rls_dataset_id = get_parameters().get('rls-dataset-id')
        rls_dataset_status = get_parameters().get('rls')
        if rls_dataset_status == 'CLEAR':
            logger.debug('deleting rls')
            if "RowLevelPermissionDataSet" in compiled_dataset:
                del compiled_dataset["RowLevelPermissionDataSet"]
            if isinstance(found_dataset, Dataset) and "RowLevelPermissionDataSet" in found_dataset.raw:
                del found_dataset.raw["RowLevelPermissionDataSet"]

        elif rls_dataset_id or rls_dataset_status:
            if not rls_dataset_id:
                for ds in self.qs.list_data_sets():
                    print(ds)
                choices = {
                    f"{ds.get('Name')}({ds.get('DataSetId')})":ds.get('DataSetId')
                    for ds in self.qs.list_data_sets()
                    if ds.get('UseAs') == 'RLS_RULES'
                }
                if not choices:
                    raise CidCritical(f"Cannot find RLS DataSets")
                rls_dataset_id = get_parameter('rls-dataset-id', message='Select RLS dataset', choices=choices)
            rls_dataset = self.qs.describe_dataset(id=rls_dataset_id)
            if not rls_dataset:
                raise CidCritical(f"RLS DataSet {rls_dataset_id} not found")
            if not rls_dataset.is_rls:
                raise CidCritical(f"DataSet {rls_dataset_id} is not RLS")
            rls_permissions = {
                "Arn": rls_dataset.arn,
                "Status": (rls_dataset_status
                    or (found_dataset and found_dataset.rls_status)
                    or "ENABLED"
                ),
                "PermissionPolicy": "GRANT_ACCESS",
            }
            cols = [c['Name'] for c in rls_dataset.columns]
            if 'UserName' in cols or 'GroupName' in cols:
                rls_permissions['FormatVersion'] = "VERSION_1"
            elif 'UserARN' in cols or 'GroupARN' in cols:
                rls_permissions['FormatVersion'] = "VERSION_2"
            else:
                raise CidCritical(f"DataSet {rls_dataset_id} must have 'UserName'/'GroupName' or 'UserARN'/'GroupARN' columns.")
            compiled_dataset["RowLevelPermissionDataSet"] = rls_permissions

        if isinstance(found_dataset, Dataset):
            update_dataset = False
            if update:
                update_dataset = True
            elif found_dataset.name != compiled_dataset.get('Name'):
                print(f"Dataset found with name {found_dataset.name}, but {compiled_dataset.get('Name')} expected. Updating.")
                update_dataset = True
            if update_dataset and get_parameters().get('on-drift', 'show').lower() != 'override' and isatty() and not cur1_required and not cur2_required:
                while True:
                    diff = self.qs.dataset_diff(found_dataset.raw, compiled_dataset)
                    if diff and diff['diff']:
                        cid_print(f'<BOLD>Found a difference between existing dataset <YELLOW>{found_dataset.name}<END> <BOLD>and the one we want to deploy. <END>')
                        cid_print(diff['printable'])
                        choice = get_parameter(
                            param_name='dataset-' + found_dataset.name.lower().replace(' ', '-') + '-override',
                            message=f'The existing dataset is different. Override?',
                            choices=['retry diff', 'proceed and override', 'keep existing', 'exit'],
                            yes_choice='proceed and override'
                        )
                        if choice == 'retry diff':
                            unset_parameter('dataset-' + found_dataset.name.lower().replace(' ', '-') + '-override')
                            continue
                        elif choice == 'proceed and override':
                            update_dataset = True
                            break
                        elif choice == 'keep existing':
                            update_dataset = False
                            break
                        else:
                            raise CidCritical(f'User choice is not to update {found_dataset.name}.')
                    elif not diff:
                        if get_parameter(
                            param_name=found_dataset.name.lower().replace(' ', '-') + '-override',
                            message=f'Cannot get sql diff for {found_dataset.name}. Continue?',
                            choices=['override', 'exit'],
                            ) != 'override':
                            raise CidCritical(f'User choice is not to update {found_dataset.name}.')
                        update_dataset = True
                    break

            identical = Dataset.datasets_are_identical(found_dataset, compiled_dataset) # check if dataset needs an update

            if update_dataset and not identical:
                merged_dataset = Dataset.merge_datasets(compiled_dataset, found_dataset)
                # Cannot update a legacy dataset to new experience in-place — must delete and recreate
                if Dataset._is_new_experience(compiled_dataset) and not Dataset._is_new_experience(found_dataset.raw):
                    cid_print(f'<BOLD><YELLOW>Important!<END> <BOLD>Dataset <YELLOW>{found_dataset.name}<END> <BOLD>will be updated to new QuickSight Data Preparation Experience as a part of this update.<END>')
                    proceed_with_migration = self._confirm_dataset_experience_migration(found_dataset)
                    if proceed_with_migration:
                        logger.info(f'Dataset {found_dataset.name} is legacy but template uses new experience. Recreating.')
                        existing_permissions = self.qs.describe_data_set_permissions(found_dataset.id)
                        self.qs.delete_dataset(found_dataset.id)
                        # Wait for deletion to complete before creating — API is async
                        for attempt in range(30):
                            try:
                                self.qs.create_dataset(merged_dataset)
                                break
                            except self.qs.client.exceptions.ConflictException:
                                logger.debug(f'Dataset deletion still in progress, waiting... (attempt {attempt + 1}/30)')
                                time.sleep(2)
                        else:
                            raise CidError(f'Timed out waiting for dataset {found_dataset.id} deletion to complete.')

                        if existing_permissions:
                            cid_print(f'Reapplying {len(existing_permissions)} permission entries to dataset {found_dataset.name}')
                            try:
                                self.qs.update_data_set_permissions(
                                    DataSetId=found_dataset.id,
                                    GrantPermissions=existing_permissions
                                )
                            except Exception as e:
                                logger.warning(f'Failed to reapply permissions for dataset {found_dataset.name} ({found_dataset.id}): {e}')
                                cid_print(f"<BOLD><YELLOW>Note:<END> Couldn't transfer existing dataset permissions to the new dataset experience for <BOLD>{found_dataset.name}<END>. If your datasets were shared with someone else, re-share them manually after update.")
                                cid_print(f'Previous permissions were:\n{json.dumps(existing_permissions, indent=2)}')
                        else:
                            cid_print(f"<BOLD><YELLOW>Note:<END> Couldn't read existing dataset permissions for <BOLD>{found_dataset.name}<END>. If your datasets were shared with someone else, re-share them manually after update.")
                    else:
                        logger.info(f'User chose to skip new experience migration for dataset {found_dataset.name}. Skipping dataset update.')
                        cid_print(f'Skipping dataset <BOLD>{found_dataset.name}<END> update.')
                        return 'skipped'  # Dataset exists and is usable, just not migrated
                else:
                    self.qs.update_dataset(merged_dataset)
                if compiled_dataset.get("ImportMode") == "SPICE":
                    dataset_id = compiled_dataset.get('DataSetId')
                    schedules_definitions = []
                    for schedule_name in dataset_definition.get('schedules', []):
                        schedules_definitions.append(self.get_definition("schedule", name=schedule_name))
                        self.qs.ensure_dataset_refresh_schedule(dataset_id, schedules_definitions)
            else:
                print(f'No update requested for dataset {compiled_dataset.get("DataSetId")} {compiled_dataset.get("Name")}={found_dataset.name} ')
        else:
            dataset_id = self.qs.create_dataset(compiled_dataset)
            if dataset_id and compiled_dataset.get("ImportMode") == "SPICE":
                schedules_definitions = []
                for schedule_name in dataset_definition.get('schedules', []):
                    schedules_definitions.append(self.get_definition("schedule", name=schedule_name))
                    self.qs.ensure_dataset_refresh_schedule(dataset_id, schedules_definitions)
        return True


    def create_or_update_view(self, view_name: str, recursive: bool=True, update: bool=False) -> None:
        # Avoid checking a views multiple times in one cid session
        update = update or get_parameters().get('update')
        logger.trace(f'create_or_update_view({view_name}, recursive={recursive}, update={update})')
        if view_name in self._visited_views:
            logger.trace(f'{view_name} is in _visited_views.skipping')
            return
        self._visited_views.append(view_name)
        logger.info(f'Processing view: {view_name}')

        # For account mappings create a view using a special helper
        if view_name in ['account_map', 'aws_accounts']:
            if view_name in self.athena._metadata.keys() and (not update and not recursive):
                print(f'Account map {view_name} exists. Skipping.')
            else:
                self.create_or_update_account_map(view_name)
            return

        # Create a view
        logger.info(f'Getting view definition {view_name}')
        view_definition = self.get_definition("view", name=view_name, noparams=True)
        if not view_definition and view_name in self.athena._metadata.keys():
            logger.info(f"Definition is unavailable but view exists: {view_name}, skipping")
            return
        if view_definition and 'crawler' in view_definition and self.is_cross_account:
            self.check_crawler_exists(view_definition['crawler']) # before any table change
        if not view_definition:
            logger.info(f"Definition is unavailable {view_name}")
            return
        logger.debug(f'View definition: {view_definition}')

        # Dynamic FOCUS consolidation view: discover tables and generate SQL dynamically
        if view_definition.get('type') == 'dynamic_focus_consolidation':
            from cid.helpers.focus_consolidation import FocusConsolidationView
            columns = view_definition.get('columns')
            focus_view = FocusConsolidationView(athena=self.athena, columns=columns)
            if focus_view.create_or_update_view():
                assert self.athena.wait_for_view(view_name), f"Failed to create/update {view_name}"
                logger.info(f'Dynamic view "{view_name}" created/updated')
            else:
                logger.warning(f'Dynamic view "{view_name}" was not created (no FOCUS tables found)')
            return

        dependencies = view_definition.get('dependsOn', {})

        # Process CUR columns
        if dependencies.get('cur') or dependencies.get('cur1'):
            self.cur1.ensure_columns(dependencies.get('cur') or dependencies.get('cur1'))
        if dependencies.get('cur2'):
            self.cur2.ensure_columns(dependencies.get('cur2'))

        if recursive:
            dependency_views = dependencies.get('views', [])
            if 'cur' in dependency_views:
                dependency_views.remove('cur')
            if 'cur2' in dependency_views:
                dependency_views.remove('cur2')
            # Discover dependency views (may not be discovered earlier)
            self.athena.discover_views(dependency_views)
            logger.info(f"Dependency views: {', '.join(dependency_views)}" if dependency_views else 'No dependency views')
            for dep_view_name in dependency_views:
                if dep_view_name not in self.athena._metadata.keys():
                    print(f'Missing dependency view: {dep_view_name}, creating')
                    logger.info(f'Missing dependency view: {dep_view_name}, creating')
                self.create_or_update_view(dep_view_name, recursive=recursive, update=update)
        view_query = self.get_view_query(view_name=view_name)
        logger.debug(f'view_query: {view_query}')
        if view_name in self.athena._metadata.keys():
            logger.debug(f'View "{view_name}" exists')
            if update:
                logger.info(f'Updating view: "{view_name}"')
                if view_definition.get('type') == 'Glue_Table':
                    print(f'Updating table {view_name}')
                    self.glue.create_or_update_table(view_name, view_query)
                else:
                    if 'CREATE EXTERNAL TABLE' in view_query.upper():
                        logger.warning('Cannot recreate table {view_name}')
                    elif 'CREATE OR REPLACE' in view_query.upper():
                        self.athena.create_or_update_view(view_name=view_name, view_query=view_query)
                    else:
                        print(f'View "{view_name}" is not compatible with update. Skipping.')
                if 'CREATE OR REPLACE VIEW' in view_query.upper() or 'CREATE VIEW' in view_query.upper():
                    logger.debug('Start waiting')
                    assert self.athena.wait_for_view(view_name), f"Failed to update a view {view_name}"
                    logger.info(f'View "{view_name}" updated')
        else: # No found -> creation
            logger.info(f'Creating view: "{view_name}"')
            if view_definition.get('type') == 'Glue_Table':
                self.glue.create_or_update_table(view_name, view_query)
                logger.info(f'Table "{view_name}" created')
            elif 'CREATE EXTERNAL TABLE' in view_query.upper():
                print(f'Creating table: "{view_name}"')
                try:
                    self.athena.execute_query(view_query)
                except CidCritical as exc:
                    logger.exception(exc)
                    pass
            else:
                self.athena.execute_query(view_query)
            assert self.athena.wait_for_view(view_name), f"Failed to create a view {view_name}"
            logger.info(f'View "{view_name}" created')

        if 'crawler' in view_definition:
            if not ('CREATE EXTERNAL TABLE' in view_query.upper() or view_definition.get('type') == 'Glue_Table'):
                raise CidCritical(f'Crawler cannot be defined for a view ({view_name}). only for a table. Pease fix resource definitions')
            location = self.glue.get_table(name=view_name, catalog=self.data_account.account_id, database=self.athena.DatabaseName).get('StorageDescriptor', {}).get('Location')
            self.create_or_update_crawler(crawler_name=view_definition['crawler'], location=location)

    def _confirm_dataset_experience_migration(self, found_dataset) -> bool:
        """Check if other dashboards use this dataset and ask the user whether to proceed
        with the new experience migration (delete/recreate). Returns True to proceed, False to skip."""
        current_dashboard_id = get_parameters().get('dashboard-id')
        other_dashboards = self.qs.find_dashboards_using_dataset(
            dataset_id=found_dataset.id,
            exclude_dashboard_ids=[current_dashboard_id] if current_dashboard_id else [],
        )

        if other_dashboards:
            dashboard_list = '\n'.join(
                f'  - {d["Name"]} ({d["DashboardId"]})'
                for d in other_dashboards
            )
            current_dashboard = get_parameters().get('dashboard-id', 'this dashboard')
            cid_print(
                f'<BOLD><RED>Warning:<END> <BOLD><RED>The following dashboards also use dataset '
                f'{found_dataset.name}:<END>\n{dashboard_list}\n\n'
                f'<BOLD><RED>Migrating to the new QuickSight Data Preparation Experience will delete and recreate '
                f'this dataset, temporarily breaking the dashboards listed above.<END>\n'
                f'We recommend proceeding, but update those dashboards immediately after updating <BOLD>{current_dashboard}<END>.\n'
                f'If you choose <BOLD>No<END>, the dataset will not be updated.'
            )
            return get_yesno_parameter(
                param_name=f'migrate-{found_dataset.name.replace("_", "-")}-new-experience',
                message=f'Proceed with new experience migration for {found_dataset.name}?',
                default='no',
            )
        else:
            return True



    def check_crawler_exists(self, crawler_name) -> None:
        """ In cross-account mode cid-cmd does not create crawlers; they must exist in the data account """
        try:
            self.glue.get_crawler(crawler_name)
        except self.glue.client.exceptions.EntityNotFoundException as exc:
            raise CidCritical(
                f'Creating Glue crawlers is not supported with --athena-profile. Create crawler {crawler_name} '
                f'and its role in the data account {self.data_account.account_id}, then run cid-cmd again.'
            ) from exc

    def create_or_update_crawler(self, crawler_name, location):
        """ Create or Update Crawler """
        if self.is_cross_account:
            self.check_crawler_exists(crawler_name)
            cid_print(f'Crawler {crawler_name} exists in the data account and is managed outside of cid-cmd. Not updating it.')
            return
        crawler_definition = self.get_definition("crawler", name=crawler_name)
        data = self.get_data_from_definition(crawler_definition)
        template = Template(json.dumps(data))

        # Filter roles trusted by Glue
        glue_trusted_roles = list(self.iam.iterate_role_names(search="Roles[?AssumeRolePolicyDocument.Statement[?Principal.Service == 'glue.amazonaws.com']].RoleName"))
        table = [fragment for fragment in location.split('/') if fragment][-1].lower().replace('-', '_')
        crawler_role = get_parameter(
            'crawler-role',
            message='Provide a crawler role name',
            choices=glue_trusted_roles + ['CidCmdCurCrawlerRole <CREATE NEW>']
        )
        if 'CREATE NEW' in crawler_role:
            crawler_role = 'CidCmdCurCrawlerRole'
            self.iam.ensure_role_for_crawler(
                s3bucket=location.split('/')[2],
                database=self.athena.DatabaseName,
                table=table,
                role_name=crawler_role
            )

        if not crawler_role.startswith('arn:'):
            crawler_role_arn = f"arn:{self.base.partition}:iam::{self.base.account_id}:role/{crawler_role}"
        else:
            crawler_role_arn = crawler_role
        params = {
            'athena_database_name': self.athena.DatabaseName,
            'crawler_role_arn': crawler_role_arn,
            'location': location,
        }
        compiled_definition = json.loads(template.safe_substitute(params))
        self.glue.create_or_update_crawler(crawler_definition=compiled_definition)


    def generic_tags_json(self, param_name='resource-tags', options=[]) -> str:
        ''' returns an sql for json tag
        '''
        def _tag_to_name(tag):
            if tag == 'line_item_iam_principal':
                return 'iam_principal'
            tag_name = (tag
                .replace('resource_tags_', '')
                .replace('cost_category_', '')
                .replace("'user_","'tag_")
                .replace('accountTag/', '')
                .replace('userAttribute/', '')
                .replace('iamPrincipal/', '')
                .replace("'aws_","'tag_aws_")
                .split("['")[-1].split("']")[0]
            )
            if not tag_name.startswith('tag_'):
                if tag.startswith('cost_category'):
                    tag_name = 'cost_category_' + tag_name
                elif "userAttribute/" in tag:
                    tag_name = 'user_attribute_tag_' + tag_name
                elif "iamPrincipal/" in tag:
                    tag_name = 'iam_principal_tag_' + tag_name
                elif tag.startswith('tags'):
                    tag_name = 'account_tag_' + tag_name
                else:
                    tag_name = 'tag_' + tag_name
            return re.sub(r'\W', '_', tag_name)

        resource_tags = get_parameters().get(param_name, None) or get_parameters().get(param_name.replace('_', '-'), None)
        tags_and_names = {_tag_to_name(tag):tag  for tag in sorted(options)}
        logger.info(f'tags_and_names = {tags_and_names}')
        logger.info(f'resource_tags = {resource_tags}')
        if isinstance(resource_tags, str):
            resource_tags = [tag for tag in resource_tags.split(',') if tag]
        if resource_tags is None:
            # group choices by their source (resource tag, IAM principal tag, cost category ...)
            grouper = TaxonomyMerger(tag_fields=sorted(set(tags_and_names.keys())))
            resource_tags = get_parameter(
                param_name,
                message='Select Cost Allocation Tags and Cost Categories to be added to datasets(WARNING: this can affect performance. Choose only the strict minimum)',
                multi=True,
                choices=grouper.grouped_choices(grouper.tag_fields),
                default=resource_tags or [],
            )

        unknown_tags = [name for name in resource_tags or [] if name not in tags_and_names]
        if unknown_tags:
            logger.warning(f'Tags {unknown_tags} are not found in the data and will be skipped. Available: {sorted(tags_and_names.keys())[:50]}')
            resource_tags = [name for name in resource_tags if name in tags_and_names]
        if not resource_tags:
            return "'{}'"
        logger.debug(f'selected_tag_names = {resource_tags}')
        pattern = r"\W"
        array = ',\n                        '.join(
            # replace all special characters with _ to allow QS read from this json (QS parseJson does not like special characters)
            [f"""('{re.sub(pattern, "_", name)}', {tags_and_names[name]})"""
            for name in resource_tags]
        )
        res = f'''
            json_format(
                CAST (
                    MAP_FROM_ENTRIES (
                        ARRAY[
                            {array}
                        ]
                    )
                AS JSON)
            )
        '''
        logger.trace(f'cur_tags_json = {res}')
        return res

    def cur_tags_json(self, cur) -> str:
        return self.generic_tags_json(
            param_name='resource-tags',
            options=cur.tag_and_cost_category_fields,
        )

    def get_view_query(self, view_name: str) -> str:
        """ Returns a fully compiled AHQ """
        # View path
        view_definition = self.get_definition("view", name=view_name)
        cur1_required = view_definition.get('dependsOn', dict()).get('cur') or view_definition.get('dependsOn', dict()).get('cur1')
        cur2_required = view_definition.get('dependsOn', dict()).get('cur2')
        cur_tags_json_required = view_definition.get('dependsOn', dict()).get('tags') == 'json'

        #if cur_required and self.cur.has_savings_plans and self.cur.has_reservations and view_definition.get('spriFile'):
        #    view_definition['File'] = view_definition.get('spriFile')
        #elif cur_required and self.cur.has_savings_plans and view_definition.get('spFile'):
        #    view_definition['File'] = view_definition.get('spFile')
        #elif cur_required and self.cur.has_reservations and view_definition.get('riFile'):
        #    view_definition['File'] = view_definition.get('riFile')
        #if view_definition.get('File') or view_definition.get('Data') or view_definition.get('data'):
        #    pass
        #else:
        #    logger.critical(f'\nCannot find view {view_name}. View information is incorrect, please check resources.yaml')
        #    raise Exception(f'\nCannot find view {view_name}')

        # Load TPL file
        data = self.get_data_from_definition(view_definition)
        if isinstance(data, dict):
            template = Template(yaml.safe_dump(data))
        else:
            template = Template(data)

        # Prepare template parameters
        columns_tpl = {
            #'athena_datasource_arn': athena_datasource.arn,
            'athena_database_name': self.athena.DatabaseName,
            'athena_table_name': view_name,
            'cur_database':    self.cur1.database   if cur1_required else None, # for backward compatibly
            'cur_table_name':  self.cur1.table_name if cur1_required else None, # for backward compatibly
            'cur1_database':   self.cur1.database   if cur1_required else None,
            'cur1_table_name': self.cur1.table_name if cur1_required else None,
            'cur2_database':   self.cur2.database   if cur2_required else None,
            'cur2_table_name': self.cur2.table_name if cur2_required else None,
            'cur_tags_json':
                self.cur_tags_json(self.cur2 if cur2_required else self.cur1)
                if cur_tags_json_required
                else None,
        }

        columns_tpl = self.get_template_parameters(
            view_definition.get('parameters', dict()),
            f'view-{view_name}-',
            columns_tpl,
        )
        logger.debug(f"Rendering template for {view_name}")
        logger.debug(str(columns_tpl))
        columns_tpl = {key: str(value) for key, value in columns_tpl.items()}
        compiled_query = template.safe_substitute(columns_tpl)

        return compiled_query

    @command
    def csv2view(self, **kwargs):
        """CSV 2 SQL"""
        input_file = get_parameter('input', message='Enter csv filename')
        file_name = os.path.splitext(os.path.split(input_file)[-1])[0]
        name = get_parameter('name', message='Enter view name', default=file_name)
        csv2view(input_file, name)

    @command
    def map(self, **kwargs):
        """Create account mapping Athena views"""
        view_name = kwargs.get('view_name', 'account_map')
        
        # Use simple/legacy mode if --simple flag is provided
        if kwargs.get('simple'):
            print("\n🔄 Using simple account mapping (legacy mode)\n")
            return self.create_or_update_account_map(view_name)
        
        # Use advanced interactive mode (default)
        mapper = AccountMapper(athena=self.athena, view_name=view_name)
        
        try:
            mapper.create_mapping(
                source_file=kwargs.get('source_file'),
                source_database=kwargs.get('source_database'),
            )
        except Exception as e:
            logger.error(f"Account mapping failed: {e}", exc_info=True)
            print(f"\n❌ Error: {e}\n")
            raise

    @command
    def teardown(self, **kwargs):
        """remove all assets created by cid"""
        dashboards = list(self.qs.dashboards.values())
        cid_print('Following dashboards and datasets will be <RED><BOLD>deleted<END><END>:')
        for dashboard in dashboards:
            cid_print(f' <RED><BOLD>{dashboard.id}<END><END> <RED>{dashboard.name} <END>')

        if not get_yesno_parameter(param_name='confirm',
            message='You selected Teardown command. It will destroy ALL dashboards, datasets and datasources created by CID. Are you sure?',
            default='no'):
            cid_print('Good')
            return

        for dashboard in list(self.qs.dashboards.values()):
            self.delete(dashboard.id)
        cid_datasource = self.qs.datasources.get('CID-CMD-Athena')
        keep_datasource = bool(cid_datasource and self.datasource_consumer_account(cid_datasource))
        kept_role = cid_datasource.role_name if keep_datasource else None
        for role_name in ('CidCmdQuickSightDataSourceRole', 'CidCmdCurCrawlerRole'):
            if role_name == kept_role:
                cid_print(f'Keeping role {role_name} because the retained DataSource CID-CMD-Athena uses it.')
                continue
            self.iam.ensure_role_does_not_exist(role_name)
        if keep_datasource:
            # cid-cmd never creates cross-account DataSources, so this one is managed outside of CID
            cid_print('Keeping DataSource CID-CMD-Athena because it uses ConsumerAccountRoleArn (not created by cid-cmd).')
        else:
            self.qs.delete_data_source('CID-CMD-Athena')

    @command
    def init_qs(self, **kwargs):
        """ Initialize QuickSight resources for deployment """
        return InitQsCommand(cid=self, **kwargs).execute()

    @command
    def create_cur_proxy(self, cur_version=None, fields=None, **kwargs):
        cid_print(f'Using CUR {self.cur.table_name}') # need to call self.cur
        cur_version = cur_version or get_parameter(
            'cur-version',
            message='Enter a version of CUR you want to create or update',
            choices=['1', '2'],
        )
        if cur_version.startswith('1'):
            cur_proxy = self.cur1
        if cur_version.startswith('2'):
            cur_proxy = self.cur2
        fields = get_parameters().get('fields', [])
        cur_proxy.metadata
        cur_proxy.proxy.fields_to_expose += (fields.split(',') if fields else [])
        cur_proxy.proxy.create_or_update_view()
        print('done')

    @command
    def create_cur_table(self, **kwargs):
        """ Initialize CUR """
        if self.is_cross_account:
            raise CidCritical(
                f'Creating a CUR table is not supported with --athena-profile. Create the CUR table in the data '
                f'account {self.data_account.account_id} (e.g. with the CID Data Exports stack), then run cid-cmd again.'
            )
        if get_parameters().get('view-cur-location'):
            s3path = get_parameters().get('view-cur-location')
        else:
            bucket = get_parameter(
                'view-cur-s3-bucket',
                message='Enter a bucket with CUR',
                choices=self.s3.list_buckets(),
            )
            s3path = get_parameter(
                'view-cur-location',
                message='Enter an S3 path. We support only 2 types of CUR path: s3://{bucket}/cur and s3://{bucket}/{prefix}/{name}/{name}',
                default=f's3://{bucket}/cur/',
            )
        path_fragments = [fragment for fragment in s3path.split('/')[3:] if fragment]

        if path_fragments == ['cur']: # our standard cur created by CID
            set_parameters({
                'view-cur-partitions': (
                    '[{"Name":"source_account_id","Type":"string"},'
                    '{"Name":"cur_name_1","Type":"string"},'
                    '{"Name":"cur_name_2","Type":"string"},'
                    '{"Name":"year","Type":"string"},'
                    '{"Name":"month","Type":"string"}]'
                )
            })
        elif len(path_fragments) == 3 and path_fragments[-1] == path_fragments[-2]: # CUR that is not created by CID but still supported
            set_parameters({'view-cur-partitions': '[{"Name":"year","Type":"string"},{"Name":"month","Type":"string"}]'})
        else:
            raise NotImplementedError(f"We support only 2 types of CUR and this is something else ({s3path}).")

        set_parameters({'crawler-cur-s3path': get_parameters().get('view-cur-location')})
        cid_print('Creating / updating CUR table')
        self.create_or_update_view(view_name='cur')
        cid_print('Please check crawler in a few minutes https://console.aws.amazon.com/glue/home?#/v2/data-catalog/crawlers')
        set_parameters({'cur-table-name': path_fragments[-1].lower().replace('-', '_')})
