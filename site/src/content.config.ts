import { docsSchema } from '@astrojs/starlight/schema';
import { defineCollection } from 'astro:content';
import { glob, type Loader } from 'astro/loaders';
import { ROOT, SOURCES, doc, slugOf } from './lib/docs.mjs';

/** The documents of the repository. Their first heading is the title. */
function repository(): Loader {
	const files = glob({ base: ROOT, pattern: SOURCES, generateId: ({ entry }) => slugOf(entry) });
	return {
		name: 'vela-repository',
		load: (context) =>
			files.load({
				...context,
				parseData: ({ id, data, filePath }) => {
					const source = SOURCES.find((source: string) => slugOf(source) === id);
					const { title, description } = doc(source);
					// Other front matter is for other tools.
					return context.parseData({ id, filePath, data: { title, description: description ?? data.description } as never });
				},
			}),
	};
}

export const collections = { docs: defineCollection({ loader: repository(), schema: docsSchema() }) };
