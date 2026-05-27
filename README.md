# 微信公众号文章数据分析

这个工具采用稳定流程：从微信公众平台导出数据文件，再导入本地 SQLite，最后用本地分析页面查看文章表现。

## 数据库

默认数据库：

```text
C:\AItest\wxmonitor\data\wxmonitor.sqlite
```

数据按两级组织：

- 第一级：监测对象，例如“第3种人”
- 第二级：监测范围，目前支持“公众号”和“视频号”

公众号数据的唯一标识是导出表里的“内容url / 内容URL / 内容链接 / 原文链接 / 链接 / url / link”等字段。视频号数据的唯一标识是“视频ID”。重复导入同一内容时，会更新该内容的最新指标，同时在快照表里保留本次导入记录。

## 导入数据

把微信后台导出的 CSV 放到 `data\downloads`，然后执行：

```powershell
cd C:\AItest\wxmonitor
python .\wxmonitor.py import-csv .\data\downloads\your-file.csv
```

指定监测对象和范围：

```powershell
python .\wxmonitor.py import-csv .\data\downloads\your-file.csv --object "第3种人" --scope "公众号"
python .\wxmonitor.py import-csv ".\data\downloads\视频号动态数据明细.csv" --object "第3种人" --scope "视频号"
```

如果微信导出的是 Excel，请先另存为 CSV 后导入。

## 启动分析页面

```powershell
python .\wxmonitor.py serve --port 8765
```

浏览器打开：

```text
http://127.0.0.1:8765
```

## 分析能力

分析页固定呈现这些核心指标：

- 阅读人数
- 分享人数
- 阅读后关注人数
- 送达阅读率
- 阅读完成率

页面支持按“文章日期”选择开始日期和结束日期，所有指标、表格、图表都会按这个时间范围刷新。

页面顶部可以选择监测对象和监测范围。公众号使用阅读人数、分享人数、阅读后关注人数、送达阅读率、阅读完成率；视频号使用播放量、分享量、关注量、推荐、完播率。

页面新增“时间段对比”模块，默认按文章日期做月度对比，也可以切换为季度或年度。对比维度包含文章数、阅读人数、分享人数、阅读后关注人数、平均送达阅读率、平均阅读完成率。

## AI 内容分析

页面提供“AI 内容分析”模块，会读取最后一次导入批次的全部文章标题和核心指标，发送给 DeepSeek 分析内容表现、阅读/分享/关注之间的关系，并给出建议。

最近一次 AI 分析会保存在本地 SQLite 中，页面打开时会自动载入；只有点击“分析最后一次导入”按钮时，才会重新调用 DeepSeek 并保存新的分析结果。

视频号的 AI 分析使用单独口径：按页面当前选择的文章日期范围，分别抽取播放量前 10 / 倒数 10，以及关注量前 10 / 倒数 10，分析内容表现高低的原因并给出建议。

在项目根目录创建 `env.local`：

```text
DEEPSEEK_API_KEY=你的 DeepSeek API Key
DEEPSEEK_MODEL=deepseek-chat
```

`env.local` 只由本地 Python 后端读取，不会输出到前端页面。

## 每周补充

每周导入新的微信后台导出 CSV 即可。由于以内容 URL 作为唯一键，重复文章不会重复计数；最新导入会覆盖该文章的当前指标，历史导入会保存在 `article_metric_snapshots` 表中，供月度、季度、年度对比使用。
