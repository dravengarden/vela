// The documents of the site. They live in the repository as plain Markdown that
// GitHub shows as well: this module knows where each one goes, and what a link
// between two of them means on the site.
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import GithubSlugger from 'github-slugger';
import remarkFrontmatter from 'remark-frontmatter';
import remarkGfm from 'remark-gfm';
import remarkParse from 'remark-parse';
import { unified } from 'unified';
import { visit } from 'unist-util-visit';
import { toString } from 'mdast-util-to-string';
import { MOVED, NAV } from '../../nav.mjs';

const INDEX = 'docs/INDEX.md';
// The build bundles this module for some pages, so its own address does not help.
export const ROOT = findRoot();
export const REPO = 'https://github.com/dravengarden/vela';
export const SITE = 'https://dravengarden.github.io';
export const BASE = '/vela/';

function findRoot() {
	const from = [process.cwd(), path.dirname(fileURLToPath(import.meta.url))];
	for (let dir of from) {
		for (; dir !== path.dirname(dir); dir = path.dirname(dir)) {
			if (existsSync(path.join(dir, INDEX)) && existsSync(path.join(dir, 'site/nav.mjs'))) return dir;
		}
	}
	throw new Error(`no directory above ${from.join(' or ')} has ${INDEX}`);
}

/** The address of a document below the base, without slashes at its ends. */
export function slugOf(source) {
	if (source === INDEX) return 'docs';
	const name = source.replace(/\.md$/, '');
	return name.startsWith('docs/') ? name : `docs/${name.toLowerCase()}`;
}

export const GROUPS = NAV.map(({ items, ...group }) => ({ ...group, sources: items }));
export const SOURCES = [INDEX, ...GROUPS.flatMap((group) => group.sources)];
const onSite = new Set(SOURCES);

const parser = unified().use(remarkParse).use(remarkFrontmatter).use(remarkGfm);

function load(source) {
	const text = readFileSync(path.join(ROOT, source), 'utf8');
	const tree = parser.parse(text);
	const slugger = new GithubSlugger();
	const headings = [];
	visit(tree, 'heading', (node) => {
		const title = toString(node);
		headings.push({ depth: node.depth, title, id: slugger.slug(title) });
	});
	const matter = /^---\n([\s\S]*?)\n---\n/.exec(text);
	const description = /^description: *(.*)$/m.exec(matter?.[1] ?? '')?.[1].replace(/^(["'])(.*)\1$/, '$2');
	const title = headings.find((heading) => heading.depth === 1)?.title;
	return { source, slug: slugOf(source), text, tree, headings, title, description, body: text.slice(matter?.[0].length ?? 0) };
}

const loaded = new Map();
/** A document with its title, headings and syntax tree. */
export function doc(source) {
	if (!loaded.has(source)) loaded.set(source, load(source));
	return loaded.get(source);
}

export function sourceOfId(id) {
	return SOURCES.find((source) => slugOf(source) === id);
}

/**
 * What a link in a document points at: `{ page, hash }` for a page of the site,
 * `{ url }` for anything else, and `{ error }` for what is not there.
 */
export function resolve(source, href) {
	if (/^[a-z][a-z+.-]*:/i.test(href)) return { url: href };
	const [file, hash = ''] = href.split('#');
	const target = file ? path.posix.normalize(path.posix.join(path.posix.dirname(source), decodeURI(file))) : source;
	if (target.startsWith('..')) return { error: `${source}: ${href} leaves the repository` };
	const full = path.join(ROOT, target);
	if (!existsSync(full)) return { error: `${source}: missing link target ${href}` };
	const isDir = statSync(full).isDirectory();
	if (hash && target.endsWith('.md') && !doc(target).headings.some((heading) => heading.id === hash)) {
		return { error: `${source}: no heading for ${href}` };
	}
	if (onSite.has(target)) return { page: target, hash };
	return { url: `${REPO}/${isDir ? 'tree' : 'blob'}/main/${target.replace(/\/$/, '')}${hash && `#${hash}`}` };
}

/** The address of a page on the site. */
export const pageUrl = (source, hash = '') => `${BASE}${slugOf(source)}/${hash && `#${hash}`}`;
/** The address of its Markdown. */
export const markdownUrl = (source) =>
	source === INDEX ? `${BASE}docs/index.md` : `${BASE}${slugOf(source)}.md`;

const hasUrl = ['link', 'image', 'definition'];

/** The Markdown of a document with links that work anywhere. */
export function portable(source) {
	const { text, body, tree } = doc(source);
	const edits = [];
	visit(tree, hasUrl, (node) => {
		const to = resolve(source, node.url);
		const url = to.page ? SITE + markdownUrl(to.page) + (to.hash && `#${to.hash}`) : to.url;
		if (!url || url === node.url) return;
		const { start, end } = node.position;
		const at = text.lastIndexOf(node.url, end.offset);
		if (at >= start.offset) edits.push([at, node.url.length, url]);
	});
	let out = text;
	for (const [at, length, url] of edits.sort((a, b) => b[0] - a[0])) {
		out = out.slice(0, at) + url + out.slice(at + length);
	}
	return out.slice(text.length - body.length).trimStart();
}

export function diagramFile(name) {
	return path.join(ROOT, 'site/src/diagrams', `${name}.svg`);
}

/** Old addresses, as `{ slug, to, anchors }` with addresses on the site. */
export function moved() {
	return Object.entries(MOVED).map(([old, { to, anchors }]) => {
		const url = (target) => {
			const found = resolve(INDEX, `../${target}`);
			if (!found.page) throw new Error(`nav.mjs: ${old} moved to ${target}: ${found.error ?? 'not a page of the site'}`);
			return pageUrl(found.page, found.hash);
		};
		return {
			slug: slugOf(old),
			page: onSite.has(old),
			to: to && url(to),
			anchors: Object.fromEntries(Object.entries(anchors).map(([id, target]) => [id, url(target)])),
		};
	});
}

/** Everything that is wrong with the documents. */
export function problems() {
	const errors = [];
	const files = readdirSync(path.join(ROOT, 'docs'), { recursive: true }).map((file) => `docs/${file}`);
	for (const file of files.filter((file) => file.endsWith('.md') && !onSite.has(file))) {
		errors.push(`${file}: not in site/nav.mjs`);
	}
	if (onSite.size !== SOURCES.length) errors.push('site/nav.mjs: a document is there twice');
	for (const source of SOURCES) {
		if (!existsSync(path.join(ROOT, source))) {
			errors.push(`site/nav.mjs: ${source} is not there`);
			continue;
		}
		const { tree, headings, description } = doc(source);
		if (headings.filter((heading) => heading.depth === 1).length !== 1 || headings[0].depth !== 1) {
			errors.push(`${source}: needs one heading of the first level, before all others`);
		}
		if (source.startsWith('docs/') && !description) errors.push(`${source}: needs a description`);
		visit(tree, hasUrl, (node) => {
			const { error } = resolve(source, node.url);
			if (error) errors.push(error);
		});
	}
	if (!errors.length) moved();
	return errors;
}
