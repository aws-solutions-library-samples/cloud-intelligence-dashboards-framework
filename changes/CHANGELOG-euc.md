# What's new in the End User Computing (EUC) Dashboard
The EUC dashboard offers a centralized solution for monitoring and optimizing Amazon WorkSpaces and WorkSpaces Applications environments by combining Cost and Usage Report (CUR) data with API-driven insights.

## Key Features and Capabilities
1. Comprehensive WorkSpaces Management: Deep visibility into usage patterns, costs, and performance metrics including user sessions, protocol usage, and operating system distribution.
2. WorkSpaces Applications Analytics: Detailed insights into fleet utilization, image builder usage, and weekend usage patterns to optimize resource allocation.
3. Enhanced Cost Optimization: Automated identification of optimization opportunities, including inefficient AutoStop instances and underutilized resources.
4. User-Level Insights: Lambda-powered features capture environmental data including username, directory information, and user connection details.
5. Performance Monitoring: Integration with CloudWatch metrics provides CPU and memory utilization data for proactive capacity management.

## EUC Dashboard - v1.0.0
* Initial release

## EUC Dashboard - v1.1.0
* Fixed filters in Metric Tab
* Removed old variables
* Added account_Map join in euc_metric_view dataset

## EUC Dashboard - v1.2.0
* Fixed filters in various graphs
* Renamed AppStream 2.0 references to WorkSpaces Applications
* Updated WorkSpaces Applications adding more insights to Fleets

## EUC Dashboard - v1.2.1
* Removed 16 filters that pointed to deleted datasets or columns, on the WorkSpaces Desktop Usage, WorkSpaces Desktops Metrics, WorkSpaces Applications Summary and EUC Cost Optimization sheets. They had no effect, but every deploy reported them as dashboard errors ([#1558](https://github.com/aws-solutions-library-samples/cloud-intelligence-dashboards-framework/issues/1558))
* **WorkSpaces Applications Summary**: Removed a tooltip field that pointed to a deleted column
* The RegionSelect parameter no longer takes a per-user default from a deleted dataset
