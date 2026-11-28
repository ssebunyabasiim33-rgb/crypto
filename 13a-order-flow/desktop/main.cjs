const { app, BrowserWindow, dialog } = require('electron');
const path = require('path');
const fs = require('fs');
const { spawn } = require('child_process');
let api = null;
let vite = null;
let mainWindow = null;

function startBackend() {
  const dataDir = path.join(app.getPath('userData'), 'data');
  fs.mkdirSync(dataDir, { recursive: true });
  const env = { ...process.env, '13A_DATA_DIR': dataDir, PYTHONUNBUFFERED: '1' };

  if (app.isPackaged) {
    const executable = path.join(process.resourcesPath, 'backend', '13a-backend.exe');
    if (!fs.existsSync(executable)) throw new Error(`13A backend is missing: ${executable}`);
    api = spawn(executable, [], { cwd: app.getPath('userData'), env, stdio: 'ignore', windowsHide: true });
  } else {
    const root = path.join(__dirname, '..');
    const backend = path.join(root, 'backend');
    const python = path.join(backend, '.venv', 'Scripts', 'python.exe');
    if (!fs.existsSync(python)) throw new Error(`Python environment not found: ${python}. Run setup.ps1 first.`);
    api = spawn(python, ['run.py'], { cwd: backend, env, stdio: 'inherit', windowsHide: true });
  }
  api.on('error', err => console.error('13A backend launch failed:', err));
  api.on('exit', (code) => {
    if (code && code !== 0) console.error(`13A backend exited with code ${code}`);
  });
}

async function createWindow() {
  mainWindow = new BrowserWindow({
    width: 1600, height: 1000, minWidth: 1050, minHeight: 680,
    title: '13A Order Flow Terminal', backgroundColor: '#080e18',
    autoHideMenuBar: true,
    webPreferences: { contextIsolation: true, nodeIntegration: false, sandbox: true }
  });
  if (app.isPackaged) {
    const renderer = path.join(process.resourcesPath, 'frontend-dist', 'index.html');
    if (!fs.existsSync(renderer)) throw new Error(`13A interface files are missing: ${renderer}`);
    mainWindow.webContents.on('did-fail-load', (_event, code, description, url) => {
      console.error('13A renderer failed to load:', code, description, url);
      dialog.showErrorBox('13A interface failed to load', `${description} (code ${code})\\n${url}`);
    });
    await mainWindow.loadFile(renderer);
  } else {
    vite = spawn(process.platform === 'win32' ? 'npm.cmd' : 'npm', ['run', 'dev', '--', '--host', '127.0.0.1'], {
      cwd: path.join(__dirname, '..'), stdio: 'inherit', windowsHide: true
    });
    await new Promise(resolve => setTimeout(resolve, 2500));
    await mainWindow.loadURL('http://127.0.0.1:5173');
  }
  mainWindow.on('closed', () => { mainWindow = null; });
}

app.whenReady().then(async () => {
  startBackend();
  await createWindow();
  app.on('activate', () => { if (BrowserWindow.getAllWindows().length === 0) createWindow(); });
}).catch(err => {
  console.error(err);
  dialog.showErrorBox('13A could not start', String(err));
  app.quit();
});

app.on('before-quit', () => {
  if (api && !api.killed) api.kill();
  if (vite && !vite.killed) vite.kill();
});
app.on('window-all-closed', () => { if (process.platform !== 'darwin') app.quit(); });
