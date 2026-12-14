# What's new in Extended Support Cost Projection

## Extended Support Cost Projection - v5.4.0

**Important:** This version adds a new view (`documentdb_extended_support_view`) and a new dataset. A forced and recursive update is required to create them.

The new Amazon DocumentDB sheet needs the Inventory module of CID Data Collection with Amazon DocumentDB instances (table `inventory_docdb_instances_data`). Update your Data Collection stack to the release that adds Amazon DocumentDB to the Inventory module before you update this dashboard; otherwise the update stops with a prerequisites error.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

* **DocumentDB Extended Support (Cost Projection)**: New sheet for Amazon DocumentDB 3.6 instance-based clusters. It shows the instances in Extended Support, the estimated monthly cost for years 1-2 (80% of the standard (not I/O-Optimized) On-Demand instance rate) and year 3 (160%), usage by account or engine version, and a per-instance cost breakdown with the cluster ID. Year 1 starts on 2026-07-01, when Extended Support billing started (enrollment started on 2026-03-31); year 3 starts on 2028-03-31 and Extended Support ends on 2029-03-30.
* **About**: Lists the covered services and the Data Collection prerequisite for Amazon DocumentDB.

## Extended Support Cost Projection - v5.3.2

**Important:** This version updates the EKS extended support view. A forced and recursive update is required to pick up the changes.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

* **EKS**: Added Kubernetes versions 1.36 (extended support from 2027-08-03 to 2028-08-02) and 1.37 (2027-12-02 to 2028-12-01) to the EKS release calendar in the view, so clusters on these versions now appear in the EKS sheet with their projected extended support cost.

## Extended Support Cost Projection - v5.3.1
* **EKS, OpenSearch and ElastiCache Extended Support (Cost Projection)**: Removed a date range filter bound to a deleted parameter. It had no effect, but every deploy reported it as a dashboard error ([#1558](https://github.com/aws-solutions-library-samples/cloud-intelligence-dashboards-framework/issues/1558))

## Extended Support Cost Projection - v5.3.0

**Important:** This update requires cid-cmd v4.4.12 or later. The Quick Sight datasets of this dashboard will be migrated to the new data preparation experience, which deletes and recreates them with the same IDs. If you have custom dataset modifications, make a copy before updating. You must run the update with `--recursive`: without it, only the dashboard is updated and the datasets stay on the previous data preparation experience.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --recursive
```

- Migrated the RDS, EKS, OpenSearch, ElastiCache and tagging datasets to the new Quick Sight data preparation experience. No changes to visuals or calculations.
- RDS view now includes usage covered by Savings Plans (`SavingsPlanCoveredUsage`), so RDS and Aurora resources in Extended Support that are covered by Database Savings Plans are no longer missing. The view update is shown as a diff during the recursive update; choose to override it to apply the change.
- RDS view no longer fails when a line item has a non-numeric vCPU value. Such rows are kept, with no vCPU-based cost.

## Extended Support Cost Projection - v5.2.3

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection
```

- Added estimated cost column to the top details table in RDS, EKS, OpenSearch, and ElastiCache sheets. The value reflects the current pricing period (Year 1-2 or Year 3) estimated cost for each resource.
- Added new KPI visuals below each existing date range bucket (3, 6, 12 months, and beyond) in all four service sheets, showing the aggregated estimated cost for resources within each time horizon.

## Extended Support Cost Projection - v5.2.2

**Important:** This version updates the definition of the ElastiCache view for the Extended Support dashboard. A forced and recursive update is required to pick up the changes.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Fixed missing `product['cache_engine']` dependency declaration in the `elasticache_extended_support_view`. This ensures CUR1 users have `product_cache_engine` included in the `cur2_proxy` MAP expression, preventing query failures when the view filters on `product['cache_engine'] = 'Redis'`.

## Extended Support Cost Projection - v5.2.1

**Important:** This version updates the tagging view Athena query and the tagging view dataset definition. A forced and recursive update is required to pick up the changes.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Joined `account_map` to the `extended_support_tagging_view` dataset so account-level taxonomy fields (e.g. OU columns) are carried through to the tagging dataset. This enables them to be included in the taxonomy candidate list during `cid-cmd` install/update, alongside the four resource datasets that already join `account_map`.
- Added `line_item_usage_account_id` to the tagging Athena view so the dataset-level join has a matching key.

## Extended Support Cost Projection - v5.2.0

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced update. Since this is a major version upgrade, the `cid-cmd` tool will ask to confirm a recursive update or not. Please make sure to confirm the recursive update by answering **yes** to continue the update process and have the view queries and datasets updated.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Moved account name resolution from Athena view queries to QuickSight dataset joins for RDS, EKS, OpenSearch, and ElastiCache datasets. This improves reliability by sourcing account names directly from the `account_map` table via a LEFT JOIN at the dataset level, avoiding dependency on the join being present in the underlying Athena views.
- Fixed visual field references for account name across RDS, EKS, OpenSearch, and ElastiCache sheets to reflect the updated dataset join structure.
- Minor visual adjustments: removed axis offsets and scrollbar range constraints on usage breakdown charts.

## Extended Support Cost Projection - v5.1.0

- Redesigned RDS, EKS, OpenSearch and Elasticache sheets layout: consolidated visuals and updated positions.
- Replaced pie chart with a stacked bar chart showing hours of usage grouped by a dynamic dimension.
- Added "Group By" parameter control allowing users to switch between Account and Engine Version and selected tags groupings across usage visuals.
- Replaced static per-account and per-version breakdown charts with a dynamic timeline and a horizontal bar visual with cross-filtering support.
- Added subtitle context ("Based on last 30 days of usage") to cost breakdown and estimated cost visuals.

## Extended Support Cost Projection - v5.0.0

**Important:** This is a major version upgrade. The `cid-cmd` tool will ask to confirm a recursive update. Please make sure to confirm the recursive update by answering **yes** to continue the update process and have the new tagging dataset and Athena view deployed for the dashboard.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

- Added taxonomy (tagging) support, enabling tag-based cost analysis and filtering across all Extended Support sheets.
- New tagging view and dataset for tag aggregation by service dimensions.
- Existing RDS, EKS, OpenSearch and ElastiCache views now include tag data for use with taxonomy controls.

## Extended Support Cost Projection - v4.0.5

- OpenSearch and ElastiCache payer filters aligned with RDS and EKS filters by using "equals" comparison with "Payer" parameter.
- Adjusted payer filter behaviour to enable cross-sheet filtering.

## Extended Support Cost Projection - v4.0.4

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced update. Since this is a major version upgrade, the `cid-cmd` tool will ask to confirm a recursive update or not. Please make sure to confirm the recursive update by answering **yes** to continue the update process and have the new Elasticache dataset and Athena view deployed for the dashboard.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Adjusting OpenSearch view query to resolve instance normalization factor based on CUR product_instance_type instead of the instance type retrieved from inventory data. The inventory data will continue to provide the different domains available.
- Added OpenSearch version 1.1 to release calendar.
- Added EKS Kubernetes versions 1.33 and 1.34 to release calendar.
- Adjusted Aurora MySQL 3 year 1 start date to 2028-05-01.

## Extended Support Cost Projection - v4.0.3

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced update. Since this is a major version upgrade, the `cid-cmd` tool will ask to confirm a recursive update or not. Please make sure to confirm the recursive update by answering **yes** to continue the update process and have the new Elasticache dataset and Athena view deployed for the dashboard.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Adding Extended Support Elasticache sheet.

## Extended Support Cost Projection - v4.0.2

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced and recursive update.

If you have modified the Extended Support Cost Projection dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection
```

- Fixing existing behaviour for engine, engine version and cluster version controls where selections are being retained across sheets, resulting in mixed values being displayed in controls. New individual parameters and controls are now defined for RDS engine and engine version, EKS cluster version, and OpenSearch engine version. Filters on each sheet are associated to their new corresponding parameters.

## Extended Support Cost Projection - v4.0.1

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced and recursive update.

If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Adding/Adjusting RDS, EKS and OpenSearch release calendar dates.
- Removing year 3 start date fallback to year 1-2 start date for RDS engine versions that do not have year 3 start date. This aligns the information displayed for year 3 start date with the zero estimated cost change applied in version 4.0.0.


## Extended Support Cost Projection - v4.0.0

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced update. Since this is a major version upgrade, the `cid-cmd` tool will ask to confirm a recursive update or not. Please make sure to confirm the recursive update by answering **yes** to continue the update process and have the new OpenSearch dataset and Athena view deployed for the dashboard.

If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force
```

- Adding Extended Support OpenSearch sheet.
- Setting date range for cost estimation to be the last 30 days of usage. Estimated cost values are now always based on resource usage for the last 30 days.
- Adjusting RDS "Year 3" estimated cost to be zero when the database engine version extended support only lasts for 2 years.
- Adjusting visuals by adding labels that indicate the values and information displayed corresponds to the last 30 days.
- Removing date range filter control from all sheets.
- Adding new filter controls for engine, engine version and cluster version in the RDS, EKS and OpenSearch sheets.


## Extended Support Cost Projection - v3.1.0

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced and recursive update. If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

## Extended Support Cost Projection - v3.0.0

**Important:** This version requires the data collection version 3.2.0+. Update to this version requires a forced and recursive update. If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Adjusted RDS queries to resolve Aurora Serverless databases for versions 1 and 2.

## Extended Support Cost Projection - v2.0.0

**Important:** Update to this version requires a forced and recursive update. If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

- Added Kubernetes version 1.30 to the calendar data in the EKS view definition.

## Extended Support Cost Projection - v1.2.0

**Important:** Update to this version requires a forced and recursive update. If you have modified the Extended Support Cost Projection dashboard view queries, they will be overridden when the dashboard is updated. Consider backing-up the existing view queries if they contain custom changes you want to keep so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:

```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id extended-support-cost-projection --force --recursive
```

You will be presented with the option "proceed and override" to update the RDS and EKS views. Please choose this option to ensure changes to the underlying view queries are applied in your RDS and EKS Extended support views.

- Adding preprocessing for RDS engine versions to simplify release calendar maintenance. Major versions will be used normally except in cases where minor versions are targeted for the extended support.
- Added remaining dates for the release calendar.
- Simplified release calendar maintenance by using only major version (or major.minor for where a minor version is targeted).
- Added account names and IDs to breakdown tables.
- Added start date for RDS Extended Support Estimated Cost Breakdown visual
- Increased size of EKS Extended Support Estimated Cost Breakdown to shows more items without scrolling
- Added action filters for all visuals in the dashboard

## v1.1.0
* Includes EKS Extended Support Cost Projection sheet.
* Adjusted titles for visuals showing estimated costs. Estimates are based on resource usage over a given period of time.
* Adjusted names for calculated fields and parameters.


## v1.0.0
* Initial release
* Includes RDS Extended Support Cost Projection and About sheets.
