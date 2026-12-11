# CHANGELOG
All notable changes to this project are documented in this file.

Inspired from [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)

## [Unreleased 3.x](https://github.com/opensearch-project/anomaly-detection/compare/3.7...HEAD)

### Features
- Add runtime PPL-backed anomaly detector source support ([#1718](https://github.com/opensearch-project/anomaly-detection/pull/1718))
### Enhancements
- Validate index access on run-once and start ([#1811](https://github.com/opensearch-project/anomaly-detection/pull/1811))
### Bug Fixes
- Read and delete detector and forecaster configs as the plugin subject instead of in a stashed context, run the profile's source index searches as the config owner, and limit the result delete to the anomaly result indices ([#1823](https://github.com/opensearch-project/anomaly-detection/pull/1823))
- Return the detector and forecaster counts each stats request computed instead of reading them back from stats shared across requests ([#1790](https://github.com/opensearch-project/anomaly-detection/pull/1790))
- Make PluginClient a subclass of the common-utils PluginClient, which notifies listeners in the caller's thread context without leaving it on the responding thread or dropping response headers, and accepts only a single PluginSubject ([#1790](https://github.com/opensearch-project/anomaly-detection/pull/1790))
- Return detector statistics when the detector-type field is unmapped instead of failing with an aggregation cast error ([#1775](https://github.com/opensearch-project/anomaly-detection/pull/1775))
- Align PPL transport requests with the SQL plugin's analyze and partial-result fields ([#1775](https://github.com/opensearch-project/anomaly-detection/pull/1775))
- Prevent historical high-cardinality analyses from remaining stuck in `RUNNING` after task-slot scale-down and support nullable absolute-threshold rule operators during remote dispatch ([#1782](https://github.com/opensearch-project/anomaly-detection/pull/1782))
- Align PPL transport requests with the SQL plugin's async query fields, which replaced the removed partial-result flag ([#1798](https://github.com/opensearch-project/anomaly-detection/pull/1798))
### Infrastructure
- Add SPDX license header checker and missing headers ([#1771](https://github.com/opensearch-project/anomaly-detection/pull/1771))
- Add a cross-cluster caller index access integration test ([#1812](https://github.com/opensearch-project/anomaly-detection/pull/1812))
- Add a cross-cluster integration test task (`integTestCrossCluster`), base class and workflow, and fix `:run -PdualCluster=true` with security enabled
- Cover historical PPL analysis and verify serialized feature results in integration tests ([#1775](https://github.com/opensearch-project/anomaly-detection/pull/1775))
- Close regular and admin HTTPS test connections before shutting down REST clients to prevent selector assertions and thread leaks; provide valid timestamp mappings for featureless detector tests ([#1775](https://github.com/opensearch-project/anomaly-detection/pull/1775))
- Stabilize empty-index detector integration tests by mapping the detector time field before checking for documents ([#1787](https://github.com/opensearch-project/anomaly-detection/pull/1787))
- Use valid index permission names in secure integration test roles ([#1798](https://github.com/opensearch-project/anomaly-detection/pull/1798))
### Documentation
### Maintenance
- Deprecate `filter_by_backend_roles` for anomaly detection and forecasting, targeting removal in 4.0 ([#1781](https://github.com/opensearch-project/anomaly-detection/pull/1781))
- Rename the resource sharing feature flag to the non-experimental key ([#1778](https://github.com/opensearch-project/anomaly-detection/pull/1778))
- Increment version to 3.9.0-SNAPSHOT and declare the Jackson 2 core dependency required by PPL response parsing and Random Cut Forest serialization ([#1775](https://github.com/opensearch-project/anomaly-detection/pull/1775))
### Security
- Bump guava from 33.5.0-jre to 33.7.2-jre to address CVE-2026-102554 ([#1808](https://github.com/opensearch-project/anomaly-detection/pull/1808))
- Bump urllib3 floor in dataGeneration from 2.7.0 to 2.8.0 to address CVE-2026-97689 and CVE-2026-97687 ([#1808](https://github.com/opensearch-project/anomaly-detection/pull/1808))
### Refactoring
- Route system index access through the plugin client instead of stashing the thread context ([#1790](https://github.com/opensearch-project/anomaly-detection/pull/1790))
