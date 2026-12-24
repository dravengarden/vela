import { unified } from '@astrojs/markdown-remark';
import sitemap from '@astrojs/sitemap';
import starlight from '@astrojs/starlight';
import { defineConfig, passthroughImageService } from 'astro/config';
import { checks } from './src/lib/check.mjs';
import { BASE, doc, GROUPS, moved, REPO, SITE, slugOf } from './src/lib/docs.mjs';
import { rehypeTables, remarkRepository } from './src/lib/remark.mjs';
import { day, night } from './src/lib/themes.mjs';
import { BADGES, TITLES } from './nav.mjs';

const gone = moved().filter((old) => !old.page).map((old) => `${SITE}${BASE}${old.slug}/`);
const plain = { frame: 'none' };

export default defineConfig({
	site: SITE,
	base: BASE,
	trailingSlash: 'always',
	image: { service: passthroughImageService() },
	markdown: {
		processor: unified({ remarkPlugins: [remarkRepository], rehypePlugins: [rehypeTables], smartypants: false }),
	},
	integrations: [
		sitemap({ filter: (page) => !gone.includes(page) }),
		starlight({
			title: 'Vela',
			description: 'Local OpenTelemetry storage and diagnosis that says what it cannot see.',
			logo: { dark: './src/assets/logo-dark.svg', light: './src/assets/logo-light.svg', replacesTitle: true },
			favicon: '/assets/vela-icon.svg',
			social: [{ icon: 'github', label: 'GitHub', href: REPO }],
			customCss: ['./src/styles/docs.css'],
			disable404Route: true,
			credits: false,
			tableOfContents: { minHeadingLevel: 2, maxHeadingLevel: 3 },
			components: {
				EditLink: './src/components/PageLinks.astro',
				Head: './src/components/Head.astro',
				MarkdownContent: './src/components/MarkdownContent.astro',
			},
			expressiveCode: {
				themes: [night, day],
				useStarlightUiThemeColors: false,
				defaultProps: { overridesByLang: { 'bash,sh,console,text,http': plain } },
				styleOverrides: {
					borderRadius: '0.75rem',
					borderColor: 'var(--sl-color-hairline)',
					codeFontFamily: 'var(--__sl-font-mono)',
					codeFontSize: '0.83rem',
					codeLineHeight: '1.7',
					uiFontFamily: 'var(--__sl-font)',
					frames: {
						shadowColor: 'transparent',
						editorTabBarBackground: 'transparent',
						editorActiveTabBackground: 'transparent',
						editorActiveTabIndicatorTopColor: 'transparent',
						editorActiveTabIndicatorBottomColor: 'var(--sl-color-text-accent)',
					},
				},
			},
			sidebar: GROUPS.map(({ label, collapsed, sources }) => ({
				label,
				collapsed: collapsed ?? false,
				items: sources.map((source) => ({
					label: TITLES[source] ?? doc(source).title,
					slug: slugOf(source),
					...(BADGES[source] && { badge: { text: BADGES[source], variant: 'note' } }),
				})),
			})),
		}),
		// After the others, as it reads what they wrote.
		checks(),
	],
});
