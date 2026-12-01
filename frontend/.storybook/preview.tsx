import type { Preview } from '@storybook/react-vite';
import { Theme } from '@carbon/react';
import '@carbon/styles/css/styles.css';
import '../src/workbench.css';

const preview: Preview = {
  decorators: [Story => <Theme theme="g10" className="workbench" style={{ minHeight: 'auto', padding: '1rem' }}><Story /></Theme>],
  parameters: { a11y: { test: 'error' } },
};
export default preview;
