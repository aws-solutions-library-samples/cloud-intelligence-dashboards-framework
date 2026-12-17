# What's new in the OASIS Dashboard

OASIS (Ops Agent Spaces, Insights & Statistics) gives a single pane of glass for AWS Ops Agent usage across one or many AWS organizations, their accounts, and Regions: the agent runs it carried out, the investigations it handled and what they produced, and how your teams work with the agent through chat.

## Key Features and Capabilities

1. **Adoption across the organization**: Agent runs, accounts and Agent Spaces using the agent, active agent hours and metered hours from AWS billing usage, with month-over-month trends, a Group By control (run type, account, Region, Agent Space, payer, status) and a Show switch between agent runs and active agent hours
2. **Investigation results**: Investigations handled, root causes identified, time to first finding and to conclusion, and a flow chart between two dimensions of your choice (for example Account → Result or Origin → Result)
3. **How investigations start**: Agent recommendation, integration or alarm through a webhook, or a person in the console
4. **Actions that take investigations further**: Gaps recorded by the agent grouped by the action you can take, patterns across investigations, and tool errors grouped by cause
5. **Outcomes to act on**: Investigation progress by stage, resources that appear most often across investigations, mitigations proposed by the agent, and the reasoning trail of each investigation
6. **Chat usage**: Chats started, intent, conversation depth, time of day, tools, AWS services, skills and custom agents used, and actions taken from chat
7. **Tools, skills and code change risk analysis**: The most used tools and skills, and verdicts of code change risk analysis runs per week and by reviewed change
8. **Ask with AWS Quick**: Ask the AWS Quick chat agent about the OASIS datasets in plain language

## OASIS Dashboard - v1.0.0

* Initial release
* 3 tabs: Executive Summary, Investigations, Chats
* Plus an About tab with dashboard information and credits
* 73 visuals: 26 KPIs, 26 bar charts, 7 pie charts, 8 tables (including 6 pivot tables), 2 line charts, 1 flow chart, 1 heat map, 1 word cloud and 1 insight
* 5 SPICE datasets on a daily refresh, with account names from `account_map`
* Requires CID Data Collection v3.14.13 or later with the AWS Ops Agent module enabled (`IncludeOpsAgentModule`)
