// The menu of the site, by the files of the pages. Every document in docs/ must be here.

export const NAV = [
	{
		label: 'Get started',
		items: [
			'docs/getting-started.md',
			'docs/install.md',
			'docs/integration.md',
			'docs/tutorials/compare-agent-variants.md',
		],
	},
	{
		label: 'Guides',
		items: [
			'docs/guides/errors.md',
			'docs/guides/views.md',
			'docs/guides/agent-contexts.md',
			'docs/guides/connect-an-agent.md',
			'docs/guides/alerts.md',
			'docs/guides/retention.md',
			'docs/guides/limits.md',
			'docs/guides/journal.md',
			'docs/guides/prometheus.md',
			'docs/guides/metric-intervals.md',
			'docs/guides/remote-reads.md',
			'docs/guides/troubleshooting.md',
		],
	},
	{
		label: 'Concepts',
		items: [
			'docs/concepts/coverage.md',
			'docs/architecture.md',
			'docs/concepts/views.md',
			'docs/concepts/evals.md',
			'docs/product-contract.md',
		],
	},
	{
		label: 'Reference',
		items: [
			'docs/reference/commands.md',
			'docs/reference/configuration.md',
			'docs/query-language.md',
			'docs/reference/sql.md',
			'docs/reference/views.md',
			'docs/reference/evals.md',
			'docs/reference/statistics.md',
			'docs/reference/metric-queries.md',
			'docs/otel-mapping.md',
			'docs/storage.md',
		],
	},
	// `project` keeps these out of llms-full.txt.
	{
		label: 'Project',
		project: true,
		items: ['CHANGELOG.md', 'ROADMAP.md', 'SECURITY.md', 'CONTRIBUTING.md', 'docs/releasing.md'],
	},
	{
		label: 'Design history',
		project: true,
		collapsed: true,
		items: [
			'docs/design/sota-storage-query.md',
			'docs/design/otel-blackbox.md',
			'docs/design/metric-sizing.md',
			'docs/design/overview.md',
			'docs/design/storage.md',
			'docs/design/data-model.md',
			'docs/design/query.md',
			'docs/design/release.md',
		],
	},
];

// Names in the menu that are shorter than the heading of the page.
export const TITLES = {
	'docs/tutorials/compare-agent-variants.md': 'Tutorial: compare agents',
	'docs/guides/views.md': 'Keep numbers with views',
	'docs/guides/agent-contexts.md': 'See what an agent sent',
	'docs/guides/limits.md': 'Limit resources',
	'docs/guides/journal.md': 'Collect the journal',
	'docs/guides/remote-reads.md': 'Read from other hosts',
	'docs/guides/retention.md': 'Set retention',
	'docs/reference/evals.md': 'Trials and judgements',
	'docs/reference/statistics.md': 'Statistics',
	'CHANGELOG.md': 'Changelog',
	'ROADMAP.md': 'Roadmap',
	'SECURITY.md': 'Security',
	'CONTRIBUTING.md': 'Contributing',
	'docs/releasing.md': 'Releasing',
	'docs/design/sota-storage-query.md': 'Columnar storage',
	'docs/design/otel-blackbox.md': 'OpenTelemetry collector',
	'docs/design/overview.md': '0.2 overview',
	'docs/design/storage.md': '0.2 storage',
	'docs/design/data-model.md': '0.2 data model',
	'docs/design/query.md': '0.2 query',
	'docs/design/release.md': '0.2 release',
};

// Pages about something that is on main and in no release yet. Remove with the next release.
const NEXT = 'main';
export const BADGES = {
	'docs/tutorials/compare-agent-variants.md': NEXT,
	'docs/guides/views.md': NEXT,
	'docs/guides/agent-contexts.md': NEXT,
	'docs/concepts/views.md': NEXT,
	'docs/concepts/evals.md': NEXT,
	'docs/reference/sql.md': NEXT,
	'docs/reference/views.md': NEXT,
	'docs/reference/evals.md': NEXT,
	'docs/reference/statistics.md': NEXT,
};

// Addresses that others may have linked to: a page that is gone (`to`), and headings that are now
// somewhere else. The build fails if a new address is not there.
export const MOVED = {
	'docs/architecture.md': {
		anchors: {
			'write-path-vela-serve': 'docs/architecture.md#write-path',
			'remote-pipeline-remotesink': 'docs/architecture.md#remote-alerts',
			'read-path-zero-spof': 'docs/architecture.md#read-path',
		},
	},
	'docs/getting-started.md': {
		anchors: {
			'install-the-command': 'docs/getting-started.md#1-install-the-command',
			'start-the-collector': 'docs/getting-started.md#2-start-the-collector',
			'send-a-record': 'docs/getting-started.md#3-send-a-record',
			'ask-a-question': 'docs/getting-started.md#4-ask-a-question',
			'read-the-coverage': 'docs/getting-started.md#5-read-the-coverage',
		},
	},
	'docs/install.md': {
		anchors: {
			'supported-cli-platforms': 'docs/install.md#platforms',
			'cli-from-a-github-release-archive': 'docs/install.md#release-archive',
			'cli-via-nix-flake': 'docs/install.md#nix',
			'cli-from-source': 'docs/install.md#cargo',
			'application-integration': 'docs/integration.md',
			'upgrade-and-uninstall': 'docs/install.md#upgrade',
			'verifying-what-you-installed': 'docs/install.md#release-archive',
		},
	},
	'docs/integration.md': {
		anchors: {
			'1-run-vela-serve': 'docs/integration.md#what-vela-receives',
			'2-instrument-applications-official-otel-sdks': 'docs/integration.md#point-the-sdk-at-vela',
			'python-zero-code-auto-instrumentation': 'docs/integration.md#python',
			'nodejs--typescript': 'docs/integration.md#nodejs',
			'go-logslog--official-otel-sdk': 'docs/integration.md#go',
			'rust-tracing--official-otel-sdk': 'docs/integration.md#rust',
			'triggering-critical-remote-alerts': 'docs/guides/alerts.md#alert-on-severe-logs',
			'3-receive-signed-webhooks-specopenapiyaml': 'docs/guides/alerts.md#receive-and-verify-a-webhook',
			'metrics-from-applications-and-exporters': 'docs/integration.md#metrics',
			'capture-failures-and-correlate-requests': 'docs/integration.md#errors-and-traces',
			'inspect-retained-errors-offline': 'docs/guides/errors.md',
		},
	},
	'docs/otel-mapping.md': {
		anchors: {
			'not-mapped-in-020': 'docs/otel-mapping.md#not-mapped',
		},
	},
	'docs/product-contract.md': {
		anchors: {
			'collection-and-durability': 'docs/product-contract.md#collecting',
			'diagnostics': 'docs/product-contract.md#answers',
			'metrics-and-delivery': 'docs/product-contract.md#privacy-and-access',
		},
	},
	'docs/query-language.md': {
		anchors: {
			'vela-metrics': 'docs/guides/metric-intervals.md#vela-metrics',
			'raw-metric-queries': 'docs/reference/metric-queries.md',
			'read-only-sql-vela-sql': 'docs/reference/sql.md',
			'sql-dialect': 'docs/reference/sql.md#dialect',
			'rates-and-quantiles': 'docs/reference/sql.md#rates-and-quantiles',
			'older-than-the-records': 'docs/reference/views.md#the-table-view_name',
			'sql-limits': 'docs/reference/sql.md#limits',
			'compare-runs': 'docs/reference/evals.md',
			'agent-contexts': 'docs/guides/agent-contexts.md',
		},
	},
	'docs/runbook.md': {
		to: 'docs/INDEX.md',
		anchors: {
			'fleet-hub': 'docs/guides/remote-reads.md#a-hub-for-many-hosts',
			'resident-local-query-socket-serverquery_socket': 'docs/guides/remote-reads.md#a-query-socket-for-local-processes',
			'journal-acquisition-on-linux': 'docs/guides/journal.md',
			'limit-memory-cpu-disk-and-network': 'docs/guides/limits.md',
			'the-server': 'docs/guides/limits.md#the-server',
			'queries': 'docs/guides/limits.md#queries',
			'inspect-a-stream': 'docs/guides/troubleshooting.md#inspect-a-stream',
			'per-stream-configuration-overrides-streams': 'docs/guides/retention.md#for-one-service',
			'keep-answers-longer-than-records-views': 'docs/guides/views.md',
			'who-maintains-a-stream': 'docs/guides/retention.md#streams-without-a-server',
			'change-retention-or-rotation': 'docs/guides/retention.md#streams-without-a-server',
			'merge-metric-blocks-now': 'docs/guides/retention.md#merge-metric-blocks-now',
			'disk-full': 'docs/guides/troubleshooting.md#disk-full',
			'owner-busy': 'docs/guides/troubleshooting.md#owner-busy',
			'damaged-segments': 'docs/guides/troubleshooting.md#damaged-segments',
			'move-away-stores-of-another-version': 'docs/guides/troubleshooting.md#move-away-stores-of-another-version',
			'metric-intervals': 'docs/guides/metric-intervals.md',
			'emitting': 'docs/guides/metric-intervals.md#write-intervals',
			'reading': 'docs/guides/metric-intervals.md#read-intervals',
			'queries-that-do-not-exit-0': 'docs/guides/troubleshooting.md#a-query-does-not-exit-0',
			'prometheus-acquisition-and-metric-rules': 'docs/guides/prometheus.md',
			'upgrade-or-roll-back-raw-metric-storage': 'docs/guides/troubleshooting.md#upgrade-or-roll-back-raw-metric-storage',
			'reproduce-the-linux-sizing-run': 'docs/design/metric-sizing.md',
			'dense-retention': 'docs/design/metric-sizing.md#dense-retention',
			'live-ingestion-and-indexed-reads': 'docs/design/metric-sizing.md#live-ingestion-and-indexed-reads',
		},
	},
};
