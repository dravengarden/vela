// The colours of code: those of stars at night, and the same hues on paper.
const theme = (name, type, c) => ({
	name,
	type,
	colors: { 'editor.background': c.back, 'editor.foreground': c.text },
	settings: [
		{ settings: { background: c.back, foreground: c.text } },
		{ scope: ['comment', 'punctuation.definition.comment', 'punctuation.separator.prompt'], settings: { foreground: c.comment } },
		{ scope: ['punctuation', 'keyword.operator', 'meta.brace', 'keyword.other.alias'], settings: { foreground: c.mark } },
		{ scope: ['string', 'punctuation.definition.string', 'constant.other.symbol'], settings: { foreground: c.string } },
		{ scope: ['keyword', 'storage', 'variable.other.normal.shell', 'variable.language', 'constant.character.escape', 'punctuation.definition.variable'], settings: { foreground: c.keyword } },
		{ scope: ['constant.numeric', 'constant.language', 'constant.other', 'support.constant'], settings: { foreground: c.number } },
		{ scope: ['support.type.property-name', 'entity.name.tag', 'variable.other.key', 'entity.other.attribute-name', 'constant.other.option', 'support.type.property-name.toml', 'entity.name.section'], settings: { foreground: c.name } },
		{ scope: ['string.unquoted.argument', 'variable.other.assignment'], settings: { foreground: c.text } },
		{ scope: ['entity.name.function', 'entity.name.command', 'support.function'], settings: { foreground: c.call } },
	],
});

export const night = theme('vela-night', 'dark', {
	back: '#0e1529', text: '#cfd8f0', comment: '#8a97bf', mark: '#93a0c6', string: '#9be3c8',
	keyword: '#c9a9ff', number: '#ffa9c6', name: '#86b2ff', call: '#ffffff',
});
export const day = theme('vela-day', 'light', {
	back: '#f1f4fc', text: '#2b3554', comment: '#5c6789', mark: '#55608a', string: '#0a6a4e',
	keyword: '#6a3cc2', number: '#ae2459', name: '#1d52bf', call: '#0a1230',
});
