// Fails the build on documents with broken links, and on broken links in the result.
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { visit } from 'unist-util-visit';
import { BASE, doc, moved, problems, SOURCES } from './docs.mjs';
import { diagramProblem } from './remark.mjs';

function fail(errors) {
	if (errors.length) throw new Error(`the site has ${errors.length} problem(s):\n${[...new Set(errors)].sort().join('\n')}`);
}

const decode = (text) => text.replaceAll('&amp;', '&').replaceAll('&#38;', '&').replaceAll('&quot;', '"');

function brokenLinks(out) {
	const errors = [];
	const files = readdirSync(out, { recursive: true }).filter((file) => file.endsWith('.html'));
	const pages = new Map();
	const page = (file) => {
		if (!pages.has(file)) {
			const html = readFileSync(file, 'utf8');
			pages.set(file, { html, ids: new Set([...html.matchAll(/\sid="([^"]*)"/g)].map((match) => decode(match[1]))) });
		}
		return pages.get(file);
	};
	const check = (from, href) => {
		if (/^[a-z][a-z+.-]*:|^\/\//i.test(href)) return;
		const [address, hash] = href.split('#');
		const at = `${BASE}${path.relative(out, from)}`;
		const url = new URL(address.split('?')[0] || at, `https://site${at}`).pathname;
		const problem = (what) => errors.push(`${path.relative(out, from)}: ${what} ${href}`);
		if (!url.startsWith(BASE)) return problem('outside of the site:');
		let target = path.join(out, decodeURI(url.slice(BASE.length)));
		if (existsSync(target) && statSync(target).isDirectory()) target = path.join(target, 'index.html');
		if (!existsSync(target)) return problem('broken link');
		if (hash && target.endsWith('.html') && !page(target).ids.has(decodeURIComponent(hash))) problem('no such heading:');
	};
	for (const name of files) {
		const file = path.join(out, name);
		for (const [, href] of page(file).html.matchAll(/\s(?:href|src)="([^"]*)"/g)) check(file, decode(href));
	}
	for (const { slug, page: stays, to, anchors } of moved()) {
		const file = path.join(out, slug, 'index.html');
		if (!existsSync(file)) errors.push(`${slug}: the old address has no page`);
		for (const href of [to, ...Object.values(anchors)].filter(Boolean)) check(file, href);
		if (stays) {
			for (const id of Object.keys(anchors).filter((id) => page(file).ids.has(id))) {
				errors.push(`nav.mjs: ${slug} still has the heading ${id}`);
			}
		}
	}
	return errors;
}

export const checks = () => ({
	name: 'vela-checks',
	hooks: {
		'astro:config:setup': ({ command }) => {
			if (command !== 'build') return;
			const errors = problems();
			for (const source of errors.length ? [] : SOURCES) {
				visit(doc(source).tree, 'code', (node) => {
					const problem = node.lang === 'mermaid' && diagramProblem(source, node.value);
					if (problem) errors.push(problem);
				});
			}
			fail(errors);
		},
		'astro:build:done': ({ dir, logger }) => {
			const out = fileURLToPath(dir);
			fail(brokenLinks(out));
			logger.info('all links and headings are there');
		},
	},
});
