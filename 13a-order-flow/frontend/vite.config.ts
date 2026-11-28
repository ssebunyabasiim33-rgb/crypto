import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// Relative asset URLs are required when Electron loads the production build via file://.
export default defineConfig({
  base: './',
  plugins: [react()],
  server: { port: 5173 }
});
