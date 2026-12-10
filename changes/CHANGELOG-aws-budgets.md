# What's new in the AWS Budgets Dashboard

## AWS Budgets Dashboard v0.1.4:
* **Budget Summary**: Removed a tooltip field that pointed to a deleted column ([#1558](https://github.com/aws-solutions-library-samples/cloud-intelligence-dashboards-framework/issues/1558))

## AWS Budgets Dashboard v0.1.3:
```
cid-cmd update --dashboard-id aws-budgets
```
* Budgets Status Insight: the number of budgets "that will exceed the budget during the month" counted every budget, so it always equaled the total. It now counts only budgets whose forecasted spend is above the budget limit while actual spend is still below it ([#1602](https://github.com/aws-solutions-library-samples/cloud-intelligence-dashboards-framework/issues/1602))
* Budgets Status Insight: "during the month" used a hardcoded near-black text color that was invisible on dark themes. It now uses the theme text color
* Budget History and Budget Summary by &lt;Group By&gt; This Month: the legend moved to the bottom, so "Budgeted Cost" and "Forecasted Cost" are no longer cut off
