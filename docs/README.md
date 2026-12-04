# nornir-ray documentation site

The user documentation of nornir-ray, built with [Docusaurus](https://docusaurus.io/).

- The pages are Markdown files in `docs/docs/`.
- The order of the pages in the left menu is in `sidebars.ts`.
- The site title, top menu and footer are in `docusaurus.config.ts`.

## Commands

Run them from this directory. They need Node.js 20 or later.

```bash
npm ci           # install the dependencies
npm start        # serve the site on http://localhost:3000 and reload it when a page changes
npm run build    # build the static site into build/
npm run serve    # serve the built site
```

`npm run build` fails when a page links to a page or a heading that does not exist.

## Publishing

A publishing service needs these settings:

| Setting | Value |
|---------|-------|
| Root directory | `docs` |
| Build command | `npm ci && npm run build` |
| Output directory | `build` |
| Node.js version | 22, read from `.nvmrc` |

Set the environment variable `DOCS_URL` to the address the site is published at. Set
`DOCS_BASE_URL` when the site is not served from the root of that address.
