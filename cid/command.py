""" The @command decorator for Cid command entry points.

Lives outside the Cid class body so mixins in other modules (cid/data_collection.py)
can use it without a circular import.
"""
import json
import logging
import functools

from cid._version import __version__
from cid.logger import set_cid_logger
from cid.utils import get_parameters, get_loggable_parameters, set_parameters

logger = logging.getLogger('cid.common')


def command(func=None, *, resources=True):
    ''' a decorator that ensure that we logged in to AWS acc, and loaded additional resource files

    Use as ``@command``, or ``@command(resources=False)`` for commands that don't need
    the dashboards catalog (e.g. data collection commands).
    '''
    def decorator(func):
        @functools.wraps(func)
        def wrap(self, *args, **kwargs):
            self.all_yes = self.all_yes or kwargs.get('yes') # Flag params need special treatment
            if kwargs.get('verbose'): # Count params need special treatment
                self.verbose = self.verbose + kwargs.get('verbose')
            set_parameters(kwargs, all_yes=self.all_yes)
            logger.debug(json.dumps(get_loggable_parameters()))
            if not self._logger:  # pylint: disable=protected-access
                self._logger = set_cid_logger(  # pylint: disable=protected-access
                    verbosity=self.verbose,
                    log_filename=get_parameters().get('log_filename', 'cid.log')
                )
                logger.info(f'Initializing CID {__version__} for {func.__name__}')
            if not self.base:
                self.aws_login()
            if resources:
                self.load_resources()
            return func(self, *args, **kwargs)
        return wrap
    if func is not None:
        return decorator(func)
    return decorator
