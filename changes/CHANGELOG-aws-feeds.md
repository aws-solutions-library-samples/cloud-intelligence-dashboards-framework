# What's new in AWS News Feeds

## AWS News Feeds - v0.3.0
**Important:** This version adds four views (`aws_feeds_blog_post_enriched`, `aws_feeds_security_bulletin_enriched`, `aws_feeds_whats_new_view` and `aws_feeds_youtube_view`) and changes all five datasets. A forced and recursive update is required to create them. No Data Collection update is needed: the new fields are built from the tables the AWS Feeds module already collects.

If you have modified the AWS News Feeds dashboard visuals, these changes will be overridden when the dashboard is updated. Consider backing-up the existing dashboard by creating an analysis from it if you want to keep a reference to customised visuals so you can re-apply them after the update takes place.

To update run these commands in your CloudShell (recommended) or other terminal:
```
python3 -m ensurepip --upgrade
pip3 install --upgrade cid-cmd
cid-cmd update --dashboard-id aws-feeds --force --recursive
```

* **AWS Security Bulletin**: CVE details for each bulletin. The bulletins table shows the CVE IDs, the detail table shows the bulletin ID and a link to the NVD record of the first CVE, and the weekly chart shows the number of CVEs next to the number of bulletins (side by side instead of stacked). CVE IDs are read from the bulletin title and description, so a bulletin that names no CVE has none.
* **AWS Blog Posts**: New **Blogs** chart (posts per week by blog) and a **Blog** column in the posts table. The blog name comes from the post URL (`/blogs/<blog>/`). The Data Collection AWS Feeds module collects the AWS News Blog only, so the chart shows that one blog until more blogs are collected.
* **AWS Feeds Summary**: The `aws_feeds` dataset has a new `blog` column (empty for What's New, YouTube and Security Bulletin items).
* **AWS What's New, AWS Blog Posts, AWS YouTube Videos, AWS Security Bulletin**: The "Source:" line under the sheet title is left-aligned.
* **All datasets** now read Athena views. The What's New and YouTube datasets read the Data Collection tables directly before; they now read `aws_feeds_whats_new_view` and `aws_feeds_youtube_view`, which return the same columns and rows.
* **AWS Blog Posts**: Removed saved collapse states in the posts table that pointed at specific 2024 posts.

## AWS News Feeds - v0.2.0
Earlier versions were released without a changelog.
