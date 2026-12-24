import type { APIRoute } from 'astro';
import { GROUPS, SITE, markdownUrl, portable } from '../lib/docs.mjs';

// What a reader needs to use Vela. The project's own pages are in llms.txt.
const sources = GROUPS.filter(({ project }) => !project).flatMap(({ sources }) => sources);

export const GET: APIRoute = () =>
	new Response(sources.map((source) => `<!-- ${SITE}${markdownUrl(source)} -->\n\n${portable(source).trim()}\n`).join('\n\n'));
