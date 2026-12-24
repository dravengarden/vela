import type { APIRoute } from 'astro';
import { BASE, SOURCES, markdownUrl, portable } from '../lib/docs.mjs';

export const getStaticPaths = () =>
	SOURCES.map((source) => ({
		params: { page: markdownUrl(source).slice(BASE.length, -'.md'.length) },
		props: { source },
	}));

export const GET: APIRoute = ({ props }) => new Response(portable(props.source));
