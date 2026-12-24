// What the Markdown of the repository becomes on the site.
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import path from 'node:path';
import { visit, SKIP } from 'unist-util-visit';
import { diagramFile, pageUrl, resolve, ROOT } from './docs.mjs';

const ALERTS = {
	NOTE: ['note', 'Note'],
	TIP: ['tip', 'Tip'],
	IMPORTANT: ['note', 'Important'],
	WARNING: ['caution', 'Warning'],
	CAUTION: ['danger', 'Caution'],
};

/** The name of the drawing of a Mermaid block: it changes with the block. */
export const diagramName = (code) => createHash('sha256').update(`${code}\n`).digest('hex').slice(0, 12);

export function diagramProblem(source, code) {
	const file = diagramFile(diagramName(code));
	return existsSync(file)
		? undefined
		: `${source}: the Mermaid block changed; update its drawing and save it as ${path.relative(ROOT, file)}`;
}

const element = (hName, properties, children) => ({ type: 'paragraph', data: { hName, hProperties: properties }, children });

export function remarkRepository() {
	return (tree, file) => {
		const source = path.relative(ROOT, file.path);

		// The page shows its title itself.
		const title = tree.children.findIndex((node) => node.type === 'heading' && node.depth === 1);
		if (title >= 0) tree.children.splice(title, 1);

		visit(tree, ['link', 'image', 'definition'], (node) => {
			const to = resolve(source, node.url);
			if (to.page) node.url = to.page === source && to.hash ? `#${to.hash}` : pageUrl(to.page, to.hash);
			else if (to.url) node.url = to.url;
		});

		visit(tree, 'code', (node, index, parent) => {
			if (node.lang !== 'mermaid') return;
			const drawing = diagramFile(diagramName(node.value));
			const svg = existsSync(drawing) ? readFileSync(drawing, 'utf8') : '';
			parent.children[index] = {
				type: 'html',
				value: `<div class="diagram not-content" tabindex="0" role="region" aria-label="Diagram">${svg}</div>`,
			};
			return SKIP;
		});

		// A short name such as --json stays on one line.
		visit(tree, 'inlineCode', (node) => {
			if (node.value.length <= 20) node.data = { hProperties: { class: 'short' } };
		});

		// The entrance shows each entry as a card, where the dash after the link has no work.
		if (source === 'docs/INDEX.md') {
			visit(tree, 'listItem', (item) => {
				const text = item.children[0]?.children?.[1];
				if (text?.type === 'text') text.value = text.value.replace(/^ — /, ' ');
			});
		}

		// GitHub's alerts: a quote that begins with [!NOTE] or a relative of it.
		visit(tree, 'blockquote', (node) => {
			const text = node.children[0]?.children?.[0];
			const match = text?.type === 'text' && /^\[!([A-Z]+)\]\n?/.exec(text.value);
			if (!match || !ALERTS[match[1]]) return;
			const [kind, label] = ALERTS[match[1]];
			text.value = text.value.slice(match[0].length);
			if (!text.value) node.children[0].children.shift();
			node.data = { hName: 'aside', hProperties: { 'aria-label': label, class: `starlight-aside starlight-aside--${kind}` } };
			node.children = [
				element('p', { class: 'starlight-aside__title', 'aria-hidden': 'true' }, [{ type: 'text', value: label }]),
				element('div', { class: 'starlight-aside__content' }, node.children),
			];
		});
	};
}

/** A table can be wider than a phone: it scrolls in a box of its own. */
export function rehypeTables() {
	return (tree) => {
		visit(tree, 'element', (node, index, parent) => {
			if (node.tagName !== 'table' || !parent) return;
			parent.children[index] = {
				type: 'element',
				tagName: 'div',
				properties: { className: ['table-scroll'], tabIndex: 0, role: 'region', ariaLabel: 'Table' },
				children: [node],
			};
			return SKIP;
		});
	};
}
