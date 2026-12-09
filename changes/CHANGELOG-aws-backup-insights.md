# What's new in AWS Backup Insights

## AWS Backup Insights v1.0.0
* Initial release
* Sheets: Executive Summary, Backup Job Health, Operations & Trends, Incremental Backup Size, Database Backup Storage & Cost,
  Copy Jobs & DR, DR Readiness, Restore & Recovery Testing, Resource Protection & RPO, Vaults, Plans & Security, Remediation Plan,
  Definitions, About
* Per-resource RPO status and DR readiness (level-aware calculations over each resource's whole history)
* Real full / incremental backup size for EC2, EBS and Redshift (AWS Backup reports the volume size); other services show the
  AWS Backup reported size
* Aurora / RDS / DocumentDB / Neptune billed backup storage and cost from CUR 2.0 (last 6 billing periods), linked to backup and copy jobs
* Action filters on all visuals, SPICE datasets with a daily refresh
* Requires: Data Collection Backup module (backup, copy and restore jobs + backup size), Inventory module (RdsDbClusters), CUR 2.0
