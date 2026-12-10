""" click commands for Data Collection (dc-*).

cid/cli.py calls ``register(cid_command)`` once; the commands are attached to the same
click group as every other cid-cmd command (also when cid.cli runs as ``__main__``).
The logic lives in cid/data_collection.py (DataCollectionCommands, mixed into Cid).
"""
import click

COMMON_OPTIONS_HELP = """
     --stack-name TEXT                     Data Collection stack name (default: CID-DC, then search by Description)
     --cfn-source-bucket TEXT              Bucket with the published templates (default: aws-managed-cost-intelligence-dashboards)
     --dc-template PATH|URL                Use this parent template as "latest" (testing unreleased templates)
"""


def register(cid_command):
    """ Define the dc-* commands with cid.cli's cid_command decorator """

    @click.option('-v', '--verbose', count=True)
    @click.option('-y', '--yes', help='confirm all', is_flag=True, default=False)
    @cid_command
    def dc_status(ctx, **kwargs):
        ctx.obj.dc_status(**kwargs)
    dc_status.help = ("Show the deployed Data Collection stack: version, modules and nested stack status (read-only)\n\n"
                      "\b\nCommand options:" + COMMON_OPTIONS_HELP)

    @click.option('-v', '--verbose', count=True)
    @click.option('-y', '--yes', help='confirm all', is_flag=True, default=False)
    @cid_command
    def dc_list(ctx, **kwargs):
        ctx.obj.dc_list(**kwargs)
    dc_list.help = ("List Data Collection modules in the latest release and their state in this account (read-only)\n\n"
                    "\b\nCommand options:" + COMMON_OPTIONS_HELP)

    return [dc_status, dc_list]
