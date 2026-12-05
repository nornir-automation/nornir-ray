import type {SidebarsConfig} from '@docusaurus/plugin-content-docs';

const sidebars: SidebarsConfig = {
  docs: [
    'index',
    {
      type: 'category',
      label: 'Getting started',
      collapsed: false,
      items: ['getting-started/installation', 'getting-started/quickstart'],
    },
    {
      type: 'category',
      label: 'How it works',
      collapsed: false,
      items: [
        'how-it-works/overview',
        'how-it-works/one-run',
        'how-it-works/sessions',
        'how-it-works/what-changes-for-your-tasks',
      ],
    },
    {
      type: 'category',
      label: 'Deployment',
      collapsed: false,
      items: [
        'deployment/choose-a-deployment',
        'deployment/single-machine',
        'deployment/cluster',
        'deployment/security',
      ],
    },
    {
      type: 'category',
      label: 'Guides',
      items: [
        'guides/configure-the-runner',
        'guides/deadlines-and-cancellation',
        'guides/operations',
        'guides/where-each-host-ran',
        'guides/troubleshooting',
      ],
    },
    {
      type: 'category',
      label: 'Internal components',
      items: [
        'internals/components',
        'internals/stand-in-task',
        'internals/worker',
        'internals/host-assignment',
        'internals/session-reuse',
        'internals/abandoned-calls',
        'internals/ray-connection',
      ],
    },
    {
      type: 'category',
      label: 'Reference',
      items: [
        'reference/runner-options',
        'reference/host-inventory',
        'reference/python-api',
        'reference/errors',
      ],
    },
  ],
};

export default sidebars;
