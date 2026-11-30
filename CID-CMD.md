# Command Tool CID-CMD

Cloud Intelligence Dashboards provides a python tool for installation and upgrade of Dashboards. This tool can also export dashboards to deployable artifacts including QuickSight Dashboards, Athena Views, Glue Tables etc.

CID is also provided in a form of CloudFormation templates. See detailed instructions in the [AWS Documentation](https://docs.aws.amazon.com/guidance/latest/cloud-intelligence-dashboards/deployment-in-global-regions.html) site.


## Before you start
1. :heavy_exclamation_mark: Complete the prerequisites for respective dashboard.
2. :heavy_exclamation_mark: [Specifying a Query Result Location Using a Workgroup](https://docs.aws.amazon.com/athena/latest/ug/querying.html#query-results-specify-location-workgroup)
3. :heavy_exclamation_mark: Make sure QuickSight [Enterprise edition](https://aws.amazon.com/premiumsupport/knowledge-center/quicksight-enterprise-account/) is activated.

## Command line tool cid-cmd

#### Demo: Deployment of Dashboards with cid-cmd tool

   [![asciicast](https://asciinema.org/a/467770.svg)](https://asciinema.org/a/467770)

#### Install

1. Launch [AWS CloudShell](https://console.aws.amazon.com/cloudshell/home) or your local shell

2. Install Python package cid-cmd
    ```bash
    pip3 install --upgrade cid-cmd
    ```

    > **AWS CloudShell note:** If upgrading from a pre-installed version and `cid-cmd` fails with `cannot execute: required file not found`, run the following to regenerate the launcher with the correct interpreter:
    > ```bash
    > python3 -m pip install --force-reinstall cid-cmd
    > ```

#### Dashboard Deployment

```bash
cid-cmd deploy
```


#### Cross-account deployment (hub-and-spoke)
To run QuickSight in one account and keep Athena, Glue and the data in another account (for example the Data Collection account), add `--athena-profile` with an AWS profile for a role in the data account and `--quicksight-datasource-id` with an Athena DataSource that uses `ConsumerAccountRoleArn`. CLI only. See [Cross-account (hub-and-spoke)](docs/cid-cmd.md#cross-account-hub-and-spoke) for the required roles, checks and limitations.

#### Update existing Dashboards
Update only Dashboard
```bash
cid-cmd update
```
Update dashboard and all dependencies (Datasets and Athena View). WARNING: this will override any customization of SQL files and Datasets.
```bash
cid-cmd update --force --recursive
```

#### Show Dashboard Status
Show dashboards status

```bash
cid-cmd status
```
[<img width="558" alt="status" src="https://github.com/aws-samples/aws-cudos-framework-deployment/assets/82834333/cae2015f-0f81-4593-80b3-c67ec1200fcd">](https://www.youtube.com/watch?v=ivr1MoGaApM)

#### Refresh Dashboard Datasets
Refresh datasets for a specific dashboard to pull the latest data from Athena into QuickSight SPICE

```bash
cid-cmd refresh --dashboard-id <dashboard-id>
```

If no dashboard ID is provided, you will be prompted to select from available dashboards.


####  Share QuickSight resources
```bash
cid-cmd share
```

#### Initialize Amazon QuickSight
One time action to initialize Amazon QuickSight Enterprise Edition.

```bash
cid-cmd init-qs
```

#### Initialize CUR
One time action to initialize Athena table and Crawler from s3 with CUR data. Currently only CUR1 supported.

```bash
cid-cmd init-cur
```

#### Create CUR proxy
There are 2 CUR formats that `cid-cmd` supports. CUR1 and CUR2 have slightly different fields structure. Each dashboard can be developed using CUR2 or CUR1, but on installation `cid-cmd` will deploy a special Athena View "CUR proxy". This View will play a role of compatibility layer between the CUR version used by Dashboard and available CUR. This View can be extended as new dashboard request CUR fields.

Please note that Cost Allocation Tags and Cost Categories are not present in CUR Proxy by default. You will need to add these fields by modifying CUR Proxy in Athena or using `cid-cmd` tool:

For CUR2 proxy (using CUR1 data as source)
```bash
cid-cmd create-cur-proxy -vv \
   --cur-version '2' \
   --cur-table-name 'mycur1' \
   --athena-workgroup 'primary' \
   --fields "resource_tags['user_cost_center'],resource_tags['user_owner']"
```

For CUR1 proxy (using CUR2 data as source)
```bash
cid-cmd create-cur-proxy -vv \
   --cur-version '1' \
   --cur-table-name 'mycur2' \
   --athena-workgroup 'primary' \
   --fields "resource_tags_user_cost_center,resource_tags_user_owner"
```


#### Create Quick Agent
Create a Quick Agent (an AI advisor) and its knowledge Space over CID dashboards that are **already deployed**. This command never deploys dashboards and never provisions the data layer (CUR, Data Exports, Data Collection). When dashboards are missing it points to the CID deployment guidance instead of deploying anything; with none of them deployed it stops before creating anything. When the agent is already deployed, it shows what differs from the catalog and asks whether to update instead. See the [create-agent command reference](docs/cid-cmd.md#create-agent) for details.

```bash
cid-cmd create-agent
```

Create Agent Command Options:
```
 --agent-id TEXT                   Agent id from the catalog (a picker is shown when omitted)
 --space TEXT                      Name of a Space to use instead of the per-agent default Space (bring-your-own Space)
 --on-drift (show|override)        'show' (default): only add what the catalog lists; 'override': detach Spaces and action connectors and remove Space dashboards/datasets the catalog does not list (listed and confirmed first)
 --update (yes|no)                 When the agent is already deployed, update it without prompting ('no' exits with guidance)
 --confirm-create (yes|no)         For a new agent, answer the confirmation shown after the dependency summary (default: yes)
```

Example with a bring-your-own Space:
```bash
cid-cmd create-agent --agent-id finops --space 'My Team Space'
```

#### Update Quick Agent
Update a deployed CID-managed Quick Agent to match the catalog (for example after a persona change). Shows which catalog-managed fields drifted and asks for confirmation before overriding them. Spaces, action connectors and Space resources are reconciled additively by default: anything added outside the catalog is kept. Use `--on-drift override` to make them match the catalog exactly (every removal is listed and confirmed first).

```bash
cid-cmd update-agent --agent-id finops
```

Update Agent Command Options:
```
 --agent-id TEXT                   Agent id from the catalog (a picker is shown when omitted)
 --space TEXT                      Name of a Space to use instead of the per-agent default Space (bring-your-own Space)
 --on-drift (show|override)        'show' (default): only add what the catalog lists; 'override': detach Spaces and action connectors and remove Space dashboards/datasets the catalog does not list (listed and confirmed first)
 --repair                          Detach and re-attach the agent Spaces to rewrite the links (recovers an agent whose Space shows as unavailable although it describes as healthy)
```

#### List Quick Agents
List catalog agents with their summary, Space and live deployment status. Deployed agents are marked with a check indicator. Each entry also lists the dashboards of the agent's Space with their deployment state (✓/✗).

```bash
cid-cmd list-agents
```

#### Delete Quick Agent
Delete a CID-managed Quick Agent. Deletion is gated by a yes/no confirmation defaulting to `no`, refuses agents that were not created by CID, and never deletes any dashboard.

```bash
cid-cmd delete-agent --agent-id finops
```

Delete Agent Command Options:
```
 --agent-id TEXT                   Agent id to delete
 --delete-space                    Also delete the Agent's Space when no other CID-managed agent depends on it (also cleans up the Space of an already deleted agent)
```

#### Delete Dashboard and all dependencies unused by other
Delete Dashboards and all dependencies unused by other CID-managed dashboards.(including QuickSight datasets, Athena views and tables)
```bash
cid-cmd delete
```

Delete Command Options:
```
 --dashboard-id TEXT QuickSight dashboard id
 --athena-database TEXT Athena database
```

#### Export
The command `export` lets you download or share a customized dashboard with another AWS Account. It takes the QuickSight Analysis as an input and generates all the assets needed to deploy your Analysis into another AWS Account. This command will generate a yaml file with a description of the Dashboard and all required Datasets. Also this command generates a QuickSight Template in the current AWS Account that can be used for Dashboard deployment in other accounts. The resource file can be used with all other cid commands. Both accounts must have relevant Athena Views and Tables.

Export from account A:
```
cid-cmd export
```

Deployment to account B:
```
cid-cmd deploy --resources ./mydashboard.yaml
```

#### See available commands and command line options
```
cid-cmd --help
```

#### CSV to Athena View
Generate and SQL file for Athena View for CSV file

```
cid-cmd csv2view --input my_mapping.csv --name my_mapping
```
This command generates a SQL file that you can execute. Please mind [Athena Service Limit for Query Size](https://docs.aws.amazon.com/athena/latest/ug/service-limits.html#service-limits-query-string-length).



## Troubleshooting and Support
If you experience unexpected behaviour of the `cid-cmd` script please run `cid-cmd` in debug mode:

```bash
cid-cmd -vv [command]
```
    
This will produce a log file in the same directory that were at the tile of launch of cid-cmd. 

:heavy_exclamation_mark:Inspect the produced debug log for any sensitive information and anonymize it.

We encourage you to open [new issue](https://github.com/aws-samples/aws-cudos-framework-deployment/issues/new) with description of the problem and attached debug log file.
