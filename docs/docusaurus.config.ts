import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import {themes as prismThemes} from 'prism-react-renderer';

const repository = 'https://github.com/nornir-automation/nornir-ray';

const config: Config = {
  title: 'nornir-ray',
  tagline: 'Run Nornir tasks on a Ray cluster',

  // The address the site is published at. Set DOCS_URL and DOCS_BASE_URL in the publishing
  // service when the site is not served from the root of this address.
  url: process.env.DOCS_URL ?? 'https://nornir-ray.pages.dev',
  baseUrl: process.env.DOCS_BASE_URL ?? '/',

  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',

  markdown: {
    mermaid: true,
    hooks: {
      onBrokenMarkdownLinks: 'throw',
    },
  },
  themes: ['@docusaurus/theme-mermaid'],

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  presets: [
    [
      'classic',
      {
        docs: {
          // The documentation is the whole site: its first page is the home page.
          routeBasePath: '/',
          sidebarPath: './sidebars.ts',
          editUrl: `${repository}/tree/main/docs/`,
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    navbar: {
      title: 'nornir-ray',
      items: [
        {type: 'doc', docId: 'getting-started/quickstart', label: 'Quickstart', position: 'left'},
        {type: 'doc', docId: 'how-it-works/overview', label: 'How it works', position: 'left'},
        {type: 'doc', docId: 'deployment/choose-a-deployment', label: 'Deployment', position: 'left'},
        {type: 'doc', docId: 'reference/runner-options', label: 'Reference', position: 'left'},
        {href: repository, label: 'GitHub', position: 'right'},
      ],
    },
    footer: {
      links: [
        {
          title: 'Documentation',
          items: [
            {label: 'Quickstart', to: '/getting-started/quickstart'},
            {label: 'How it works', to: '/how-it-works/overview'},
            {label: 'Runner options', to: '/reference/runner-options'},
          ],
        },
        {
          title: 'Related projects',
          items: [
            {label: 'Nornir', href: 'https://github.com/nornir-automation/nornir'},
            {label: 'Ray', href: 'https://www.ray.io/'},
          ],
        },
        {
          title: 'Source',
          items: [{label: 'GitHub', href: repository}],
        },
      ],
      copyright: 'nornir-ray is published under the Apache-2.0 license.',
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
      additionalLanguages: ['bash', 'yaml', 'python', 'toml'],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
